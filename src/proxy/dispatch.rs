//! 所有推理尝试共享一个重试预算和一个截止时间。
use super::*;
use crate::quota::Wait;
#[derive(Clone)]
pub(super) struct Request<'a> {
    pub method: &'a warp::http::Method,
    pub url: &'a str,
    pub query: &'a str,
    pub headers: &'a warp::http::HeaderMap,
    pub body: Bytes,
    pub streaming: bool,
    pub model: &'a str,
    pub summary: String,
    pub id: &'a str,
    pub is_json: bool,
    pub start: std::time::Instant,
}

pub(super) fn failure(
    status: StatusCode,
    kind: &str,
    message: &str,
    id: &str,
    delay: Option<u64>,
) -> warp::reply::Response {
    let mut response = json_value_response(
        status,
        &serde_json::json!({"error":{
            "type":kind,"message":message,"client_req_id":id,
        }}),
    );
    if let Some(delay) = delay {
        response
            .headers_mut()
            .insert("retry-after", delay.max(1).into());
    }
    response
}

impl Proxy {
    pub(super) async fn dispatch(
        &self,
        req: Request<'_>,
    ) -> Result<warp::reply::Response, Rejection> {
        let timeout = self.timeout.request_seconds;
        let activity = self.active.track(req.id, self.metrics_model(req.model));
        let id = req.id;
        let model = req.model;
        let mut attempt = 0;

        let run = self.run_attempts(&req, &mut attempt, activity);
        match tokio::time::timeout_at((req.start + Duration::from_secs(timeout)).into(), run).await
        {
            Ok(r) => r,
            Err(_) => {
                self.metrics.event("request_timeout");
                self.active.failure(self.metrics_model(model), 504);
                warn!(client_req_id = id, model, timeout, "上游请求超时");
                failure_log::write_failure(
                    req.method.as_str(),
                    req.url,
                    req.url,
                    model,
                    "",
                    None,
                    "network_error",
                    "request deadline exceeded",
                    "",
                    &req.summary,
                    attempt.saturating_sub(1),
                    None,
                    next_req_id(),
                    id,
                    Some("request_timeout"),
                );
                Ok(failure(
                    StatusCode::GATEWAY_TIMEOUT,
                    "gateway_timeout",
                    "Upstream request timed out",
                    id,
                    None,
                ))
            }
        }
    }
    async fn acquire_key(
        &self,
        reuse: bool,
        tried: &mut Vec<u64>,
    ) -> Result<Option<InFlightGuard>, Duration> {
        let mut group_wait: Option<Duration> = None;
        // 只在新一轮上游尝试时允许复用旧密钥，令牌饥饿时不反复等待同一个桶。
        for switch in 0..=self.retry_config.max_key_switches {
            let selected = self.key_pool.acquire_excluding(tried).await;
            let handle = match selected {
                Some(h) => h,
                None if reuse && switch == 0 && !tried.is_empty() => {
                    tried.clear();
                    let Some(h) = self.key_pool.acquire_excluding(tried).await else {
                        break;
                    };
                    h
                }
                None => break,
            };
            let guard = InFlightGuard::new(handle);
            tried.push(guard.0.identity());
            match guard
                .0
                .try_consume_for(self.token_wait_ms, self.key_pool.quotas.as_ref())
                .await
            {
                Ok(()) => return Ok(Some(guard)),
                Err(Wait::Total(d)) => return Err(d),
                Err(Wait::Group(d)) => group_wait = Some(group_wait.map_or(d, |old| old.min(d))),
                Err(Wait::Key(_)) => self.metrics.event("token_wait_failed"),
            }
        }
        match group_wait {
            Some(d) => Err(d),
            None => Ok(None),
        }
    }

    async fn run_attempts(
        &self,
        req: &Request<'_>,
        current_attempt: &mut u32,

        activity: activity::RequestGuard,
    ) -> Result<warp::reply::Response, Rejection> {
        let label = self.metrics_model(req.model);
        if req.url.ends_with("/v1/chat/completions")
            && self.retirement_remaining(req.model).await > 0
        {
            let gone = failure(
                StatusCode::GONE,
                "model_retired",
                "Model retired. Update the requested model.",
                req.id,
                None,
            );

            return Ok(gone);
        }
        let slot = match &self.limit {
            Some(s) => match s.clone().try_acquire_owned() {
                Ok(permit) => Some(permit),
                Err(_) => {
                    return Ok(failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "busy",
                        "Proxy concurrency limit reached",
                        req.id,
                        Some(1),
                    ))
                }
            },
            None => None,
        };
        let mut previous = None;
        let mut tried = Vec::new();
        for attempt in *current_attempt..=self.retry_config.max_retries {
            let last = attempt == self.retry_config.max_retries
                || !(req.url.ends_with("/v1/chat/completions")
                    || req.method == warp::http::Method::GET);
            activity.stage("selecting", None);
            let selected = match self.acquire_key(previous.is_none(), &mut tried).await {
                Err(_) | Ok(None) if previous.is_some() => return Ok(previous.take().unwrap()),
                Err(wait) => {
                    return Ok(failure(
                        StatusCode::TOO_MANY_REQUESTS,
                        "shared_rate_limit",
                        "Shared rate limit reached",
                        req.id,
                        Some(wait.as_secs_f64().ceil() as u64),
                    ))
                }
                Ok(selected) => selected,
            };
            let Some(guard) = selected else {
                let unavailable = failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "no_available_keys",
                    "No available API keys",
                    req.id,
                    self.key_pool.retry_after().await,
                );
                return Ok(unavailable);
            };

            previous = None;
            activity.stage("headers", Some(guard.0.key_masked().await));
            *current_attempt = attempt.saturating_add(1);
            if attempt > 0 {
                self.metrics.inc_retry_attempt_failure();
            }
            let allow_transient = !last && attempt == 0 && self.retry_config.retry_transient;
            let result = self
                .process_upstream_attempt(&guard.0, req, allow_transient, attempt)
                .await;
            match result {
                Ok(AttemptResponse::Done(resp)) => {
                    if !resp.status().is_success() {
                        self.active.failure(label, resp.status().as_u16());
                    }
                    let auth = resp.status() == StatusCode::UNAUTHORIZED
                        && !resp.headers().contains_key("retry-after");
                    if !last && (auth || resp.status() == StatusCode::TOO_MANY_REQUESTS) {
                        previous = Some(resp);
                        continue;
                    }
                    if !resp.status().is_success() {
                        return Ok(resp);
                    }

                    activity.stage("first_content", None);
                    let handle = guard.0.clone();
                    let response = self
                        .guard_body(resp, guard, slot, &self.timeout, req.start, activity)
                        .await;
                    if response.status().is_success() {
                        self.key_pool.mark_good(&handle.key().await).await;
                    } else {
                        self.active.failure(label, response.status().as_u16());
                        self.metrics
                            .event(if response.status() == StatusCode::GATEWAY_TIMEOUT {
                                "first_content_timeout"
                            } else {
                                "stream_start"
                            });
                    }
                    return Ok(response);
                }
                Ok(AttemptResponse::Retry) => {
                    drop(guard);
                    activity.stage("backoff", None);
                    self.backoff_sleep(attempt + 1).await;
                }
                Err(AttemptError::Fatal(err)) => return Err(err),
                Err(err) => {
                    let (e, category, kind, retry) = match err {
                        AttemptError::Network(e, elapsed) => {
                            let kind = if e.is_timeout() {
                                "timeout"
                            } else if e.is_connect() {
                                "connect"
                            } else {
                                "eof"
                            };
                            (
                                e,
                                "network_error",
                                kind,
                                allow_transient
                                    && kind == "connect"
                                    && elapsed < Duration::from_secs(5),
                            )
                        }
                        AttemptError::BodyRead(e) => (e, "body_read_error", "body_read", false),
                        AttemptError::Fatal(_) => unreachable!(),
                    };
                    let key = guard.0.key().await;
                    drop(guard);
                    failure_log::write_failure(
                        req.method.as_str(),
                        req.url,
                        req.url,
                        req.model,
                        &key,
                        None,
                        category,
                        &e.to_string(),
                        "",
                        &req.summary,
                        attempt,
                        Some(kind),
                        next_req_id(),
                        req.id,
                        Some(kind),
                    );
                    self.active
                        .failure(label, if e.is_timeout() { 504 } else { 502 });
                    self.metrics.event(kind);

                    if e.is_connect() {
                        self.network_breaker.record_error();
                    }
                    if !retry {
                        return Ok(if e.is_timeout() {
                            failure(
                                StatusCode::GATEWAY_TIMEOUT,
                                "gateway_timeout",
                                "Upstream request timed out",
                                req.id,
                                None,
                            )
                        } else {
                            failure(
                                StatusCode::BAD_GATEWAY,
                                "bad_gateway",
                                "Upstream request failed",
                                req.id,
                                None,
                            )
                        });
                    }
                    activity.stage("backoff", None);
                    self.backoff_sleep(attempt + 1).await;
                }
            }
        }
        Ok(failure(
            StatusCode::BAD_GATEWAY,
            "bad_gateway",
            "Retry budget exhausted",
            req.id,
            None,
        ))
    }
}
