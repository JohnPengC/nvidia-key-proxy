//! 所有推理尝试共享一个重试预算和一个截止时间。
use super::*;
use crate::quota::Wait;

#[derive(Clone)]
pub(super) struct ModelUnavailable(pub &'static str);

use crate::routing::Requirements;

#[derive(Clone)]
pub(super) struct Request<'a> {
    pub method: &'a warp::http::Method,
    pub url: &'a str,
    pub query: &'a str,
    pub headers: &'a warp::http::HeaderMap,
    pub body: Bytes,
    pub streaming: bool,
    pub model: &'a str,
    pub alias: Option<&'a str>,
    pub summary: String,
    pub has_backup: bool,
    pub id: &'a str,
    pub json: Option<&'a serde_json::Value>,
    pub retry_capacity_on_same_model: bool,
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
    /// 只在序列化目标请求时应用该模型的上限。保留原始预算给下一候选，
    /// 同时避免为了主请求复制整段对话。
    pub(super) fn encode_target(
        &self,
        json: &mut Option<serde_json::Value>,
        raw: Bytes,
    ) -> (Bytes, String) {
        let Some(body) = json.as_mut() else {
            return (raw, body_summary(json));
        };
        let cap = body
            .get("model")
            .and_then(|v| v.as_str())
            .and_then(|id| self.empty_shell_pre_clamp_max_tokens.get(id));
        let restore = cap.and_then(|&cap| {
            let value = body.get_mut("max_tokens")?;
            (value.as_u64()? > cap).then(|| std::mem::replace(value, cap.into()))
        });
        let bytes = serde_json::to_vec(body).expect("valid JSON").into();
        let summary = body_summary(json);
        if let Some(tokens) = restore {
            json.as_mut().unwrap()["max_tokens"] = tokens;
        }
        (bytes, summary)
    }

    pub(super) async fn dispatch(
        &self,
        req: Request<'_>,
    ) -> Result<warp::reply::Response, Rejection> {
        let timeout = if req.streaming && self.request_timeout_streaming_secs > 0 {
            self.request_timeout_streaming_secs
        } else {
            self.request_timeout_secs
        };
        let id = req.id;
        let model = req.model;
        let mut attempt = 0;
        let run = self.route_models(&req, timeout, &mut attempt);
        if timeout == 0 {
            return run.await;
        }
        match tokio::time::timeout(Duration::from_secs(timeout), run).await {
            Ok(r) => r,
            Err(_) => {
                self.metrics
                    .inc_network_errors_total(self.metrics_model(model), "request_timeout");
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

    // 运行时状态可能在并发排队或等令牌期间改变，不能固定在路由预览时。
    async fn next_backup(&self, candidates: &[&str]) -> Option<usize> {
        for (index, model) in candidates.iter().enumerate() {
            if self.retirement_remaining(model).await == 0
                && !self.key_pool.all_active_blocked_for(model).await
            {
                return Some(index);
            }
        }
        None
    }

    async fn route_models(
        &self,
        original: &Request<'_>,
        timeout: u64,
        attempts: &mut u32,
    ) -> Result<warp::reply::Response, Rejection> {
        let mut targets = vec![original.model];
        let mut configured = false;
        if original.method == warp::http::Method::POST
            && original.url.ends_with("/v1/chat/completions")
        {
            if let Some(body) = original.json.filter(|v| v.is_object()) {
                let backups = self.routing.backups(original.model);
                configured = !backups.is_empty();
                if configured {
                    let needs = Requirements::from_body(body);
                    let mut estimate = None;
                    for model in backups {
                        let skip = self.routing.skip(model, &needs, || {
                            *estimate
                                .get_or_insert_with(|| estimate_json_prompt(body, &self.est_costs))
                        });
                        if skip.is_none() {
                            targets.push(model);
                        }
                    }
                }
            }
        }
        let mut switches = 0u32;
        let mut i = 0;
        loop {
            let model = targets[i];
            let remaining = &targets[i + 1..];
            let mut req = original.clone();
            req.has_backup = self.next_backup(remaining).await.is_some();
            // 明确配置的备用全部不兼容时直接交付主模型的容量错误。
            req.retry_capacity_on_same_model = !req.has_backup && (i > 0 || !configured);
            if i > 0 {
                let mut body = original.json.expect("validated fallback body").clone();
                body["model"] = model.into();
                (req.body, req.summary) = self.encode_target(&mut Some(body), Bytes::new());
                req.model = model;
                req.alias = None;
                switches += 1;
                crate::metrics::failovers().inc();
                tracing::warn!(
                    client_req_id = original.id,
                    primary = original.model,
                    target = model,
                    "切换备用模型"
                );
            }
            let mut resp = self
                .run_attempts(&mut req, remaining, timeout, attempts)
                .await?;
            let headers = resp.headers_mut();
            headers.remove("x-proxy-model");
            headers.remove("x-proxy-failover");
            if configured {
                if let Ok(value) = model.parse() {
                    headers.insert("x-proxy-model", value);
                }
                headers.insert("x-proxy-failover", switches.into());
            }
            let Some(reason) = resp.extensions().get::<ModelUnavailable>() else {
                return Ok(resp);
            };
            if *attempts > self.retry_config.max_retries || !req.has_backup {
                return Ok(resp);
            }
            let Some(next) = self.next_backup(remaining).await else {
                return Ok(resp);
            };
            i += 1 + next;
            self.metrics
                .models
                .record(self.metrics_model(model), Event::Switch(reason.0));
        }
    }

    async fn acquire_key(
        &self,
        model: &str,
        tried: &mut Vec<u64>,
    ) -> Result<Option<InFlightGuard>, Duration> {
        let mut group_wait: Option<Duration> = None;
        // 只在新一轮上游尝试时允许复用旧密钥，令牌饥饿时不反复等待同一个桶。
        for switch in 0..=self.retry_config.max_key_switches {
            let selected = self.key_pool.acquire_for(model, tried).await;
            let handle = match selected {
                Some(h) => h,
                None if switch == 0 && !tried.is_empty() => {
                    tried.clear();
                    let Some(h) = self.key_pool.acquire_for(model, tried).await else {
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
                .try_consume_for(model, self.token_wait_ms, self.key_pool.quotas.as_ref())
                .await
            {
                Ok(()) => return Ok(Some(guard)),
                Err(Wait::Total(d)) => return Err(d),
                Err(Wait::Group(d)) => group_wait = Some(group_wait.map_or(d, |old| old.min(d))),
                Err(Wait::Key(_)) => self.metrics.inc_key_switch_token_starvation(),
            }
        }
        match group_wait {
            Some(d) => Err(d),
            None => Ok(None),
        }
    }

    async fn run_attempts(
        &self,
        req: &mut Request<'_>,
        remaining: &[&str],
        timeout: u64,
        current_attempt: &mut u32,
    ) -> Result<warp::reply::Response, Rejection> {
        let label = self.metrics_model(req.model);
        if req.url.ends_with("/v1/chat/completions")
            && self.retirement_remaining(req.model).await > 0
        {
            let mut gone = failure(
                StatusCode::GONE,
                "model_retired",
                "Model retired. Update the configured model or alias.",
                req.id,
                None,
            );
            gone.extensions_mut()
                .insert(ModelUnavailable("retired_cache"));
            return Ok(gone);
        }
        let gate = self.slow.get(req.model).filter(|_| {
            req.has_backup
                && req.alias.is_some()
                && *current_attempt < self.retry_config.max_retries
        });
        let skip_slow = || {
            let mut response = failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "slow_model",
                "Primary model temporarily slow",
                req.id,
                None,
            );
            response
                .extensions_mut()
                .insert(ModelUnavailable("slow_model"));
            response
        };
        // Reserve the recovery trial before joining the concurrency queue.
        // Otherwise parallel requests queue behind the trial and all hit the primary.
        let mut permit = match gate {
            Some(g) => match g.enter() {
                Some(p) => Some(p),
                None => return Ok(skip_slow()),
            },
            None => None,
        };
        let slot = {
            let wait = Duration::from_millis(self.concurrency_queue_timeout_ms);
            let queued = std::time::Instant::now();
            let result = tokio::time::timeout(
                wait,
                ConcurrencyGuard::acquire(&self.slots, req.model, label),
            )
            .await;
            crate::metrics::observe_queue(label, queued.elapsed().as_secs_f64());
            match result {
                Ok(permit) => {
                    self.metrics.inc_concurrency_acquire_total(label, "ok");
                    permit
                }
                _ => {
                    self.metrics.inc_concurrency_acquire_total(label, "timeout");
                    return Ok(failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "queue_timeout",
                        "Model concurrency limit reached",
                        req.id,
                        Some(wait.as_secs()),
                    ));
                }
            }
        };
        // A different in-flight request can trigger cooldown while we wait.
        if permit.as_ref().is_some_and(|p| !p.is_current()) {
            if self.next_backup(remaining).await.is_some() {
                return Ok(skip_slow());
            }
            permit = None;
            req.has_backup = false;
        }
        let mut tried = Vec::new();
        let mut shells = 0;
        let mut network_retried = false;
        for attempt in *current_attempt..=self.retry_config.max_retries {
            let last = attempt == self.retry_config.max_retries;
            let selected = match self.acquire_key(req.model, &mut tried).await {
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
                let mut unavailable = failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "no_available_keys",
                    "No available API keys",
                    req.id,
                    self.key_pool.retry_after(req.model).await,
                );
                if req.has_backup && self.key_pool.all_active_blocked_for(req.model).await {
                    unavailable
                        .extensions_mut()
                        .insert(ModelUnavailable("circuit_open"));
                }
                return Ok(unavailable);
            };
            if req.has_backup && self.next_backup(remaining).await.is_none() {
                // 只剩当前目标时，继续遵守硬时限，停用提前切换和慢响应计数。
                req.has_backup = false;
                permit = None;
            }
            *current_attempt = attempt.saturating_add(1);
            if attempt > 0 {
                self.metrics.inc_retry_attempt_failure();
            }
            let result = self
                .process_upstream_attempt(&guard.0, req, last, attempt, permit.as_ref())
                .await;
            match result {
                Ok(AttemptResponse::Done(resp)) => {
                    self.network_breaker.record_success();
                    if !resp.status().is_success() {
                        return Ok(resp);
                    }
                    if shells > 0 {
                        self.metrics.inc_empty_shell_total(label, "retry_ok");
                    }
                    let idle = (timeout != 0).then(|| Duration::from_secs(timeout));
                    return Ok(lifecycle::guard_body(resp, guard, slot, idle, req.start));
                }
                Ok(AttemptResponse::Shell(body)) => {
                    self.network_breaker.record_success();
                    if self
                        .key_pool
                        .record_model_failure(&guard.0, req.model)
                        .await
                    {
                        self.metrics.inc_circuit_breaker_triggered();
                    }
                    let key = guard.0.key().await;
                    drop(guard);
                    let too_large = self.empty_shell_no_retry_prompt_tokens > 0
                        && estimate_prompt_tokens(&req.body, &self.est_costs)
                            .is_some_and(|n| n >= self.empty_shell_no_retry_prompt_tokens);
                    let retry = !last
                        && self.retry_on_empty_shell
                        && shells < self.empty_shell_retry_attempts
                        && !too_large
                        && (!self.empty_shell_probe_before_retry
                            || self.probe_upstream_health().await);
                    let reason = if retry {
                        "empty_shell_clamped_retry"
                    } else if too_large {
                        "empty_shell_no_retry_prompt_too_large"
                    } else {
                        "empty_shell_no_retry"
                    };
                    write_empty_shell_failure_log(
                        &body,
                        &req.body,
                        req.id,
                        req.model,
                        &key,
                        req.url,
                        &req.summary,
                        if shells == 0 {
                            "empty_choices_shell_first"
                        } else {
                            "empty_choices_shell_retry"
                        },
                        attempt,
                        Some(reason),
                        None,
                    );
                    self.metrics.inc_empty_shell_total(
                        label,
                        if retry {
                            "first_shell"
                        } else if shells > 0 {
                            "retry_shell"
                        } else {
                            "502"
                        },
                    );
                    if !retry {
                        let retry_info = (shells > 0).then_some((
                            self.empty_shell_retry_max_tokens,
                            shells,
                            "retry_also_empty_shell",
                        ));
                        return Ok(empty_shell_bad_gateway(
                            &req.body, &body, req.id, retry_info,
                        ));
                    }
                    if shells > 0 {
                        let delay = self
                            .empty_shell_retry_backoff_base_ms
                            .saturating_mul(1 << ((shells - 1).min(10)))
                            .min(self.empty_shell_retry_backoff_max_ms);
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    shells += 1;
                    self.metrics.inc_empty_shell_retry_attempts_total(label);
                    req.body =
                        clamp_max_tokens(&req.body, self.empty_shell_retry_max_tokens).into();
                }
                Ok(AttemptResponse::Retry) => {
                    drop(guard);
                    if attempt + 1 < self.retry_config.max_retries {
                        self.backoff_sleep(attempt + 1).await;
                    }
                }
                Err(AttemptError::Fatal(err)) => return Err(err),
                Err(err) => {
                    // A late disconnect before headers should not spend the remaining
                    // attempt on the same slow primary. Fast transport errors still retry.
                    let mut slow_disconnect = false;
                    let (e, category, kind, retry) = match err {
                        AttemptError::Network(e, elapsed) => {
                            if let Some(p) = permit
                                .as_ref()
                                .filter(|p| !e.is_connect() && p.is_slow(elapsed))
                            {
                                p.observe(elapsed, false);
                                slow_disconnect = true;
                            }
                            let kind = if e.is_timeout() {
                                "timeout"
                            } else if e.is_connect() {
                                "connect"
                            } else {
                                "eof"
                            };
                            (e, "network_error", kind, !last && !network_retried)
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
                    self.metrics.inc_network_errors_total(label, kind);
                    self.network_breaker.record_error();
                    self.key_pool.mark_transient_failure(&key).await;
                    if slow_disconnect {
                        let mut response = failure(
                            StatusCode::BAD_GATEWAY,
                            "slow_disconnect",
                            "Slow upstream disconnected before headers",
                            req.id,
                            None,
                        );
                        response
                            .extensions_mut()
                            .insert(ModelUnavailable("slow_disconnect"));
                        return Ok(response);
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
                    network_retried = true;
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
