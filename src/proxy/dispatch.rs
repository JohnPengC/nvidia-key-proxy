//! 所有推理尝试共享一个重试预算和一个截止时间。
use super::*;

pub(super) struct ModelUnavailable;

#[derive(Default)]
struct Requirements {
    tools: bool,
    images: bool,
    audio: bool,
    structured_output: bool,
    streaming: bool,
}

impl Requirements {
    fn from_body(body: &serde_json::Value) -> Self {
        let nonempty = |v: &serde_json::Value| v.as_array().is_some_and(|a| !a.is_empty());
        let mut needs = Self {
            tools: nonempty(&body["tools"])
                || nonempty(&body["functions"])
                || !body["tool_choice"].is_null()
                || !body["function_call"].is_null(),
            streaming: body["stream"] == true,
            structured_output: matches!(
                body["response_format"]["type"].as_str(),
                Some("json_object" | "json_schema")
            ),
            audio: body["modalities"]
                .as_array()
                .is_some_and(|a| a.iter().any(|v| v == "audio")),
            ..Default::default()
        };
        for msg in body["messages"].as_array().into_iter().flatten() {
            needs.tools |= matches!(msg["role"].as_str(), Some("tool" | "function"))
                || nonempty(&msg["tool_calls"])
                || !msg["function_call"].is_null();
            needs.audio |= !msg["audio"].is_null();
            for part in msg["content"].as_array().into_iter().flatten() {
                match part["type"].as_str() {
                    Some("image_url" | "input_image" | "image") => needs.images = true,
                    Some("input_audio" | "audio_url" | "audio") => needs.audio = true,
                    _ => {}
                }
            }
        }
        needs
    }

    fn supported_by(&self, caps: &crate::ModelCapabilities) -> bool {
        !(self.tools && caps.tools == Some(false)
            || self.images && caps.images == Some(false)
            || self.audio && caps.audio == Some(false)
            || self.structured_output && caps.structured_output == Some(false)
            || self.streaming && caps.streaming == Some(false))
    }
}

#[derive(Clone)]
pub(super) struct Request<'a> {
    pub method: &'a warp::http::Method,
    pub url: &'a str,
    pub headers: &'a warp::http::HeaderMap,
    pub body: Bytes,
    pub streaming: bool,
    pub model: &'a str,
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

    async fn route_models(
        &self,
        original: &Request<'_>,
        timeout: u64,
        attempts: &mut u32,
    ) -> Result<warp::reply::Response, Rejection> {
        let backups = self
            .model_fallbacks
            .get(original.model)
            .filter(|_| {
                original.method == warp::http::Method::POST
                    && original.url.ends_with("/v1/chat/completions")
            })
            .map(Vec::as_slice)
            .unwrap_or_default();
        // 先验证候选，避免为不可用的备用目标缩短主模型等待时间或消耗重试预算。
        let mut targets = vec![original.model];
        if !backups.is_empty() {
            if let Some(body) = original.json.filter(|v| v.is_object()) {
                let needs = Requirements::from_body(body);
                let mut estimate = None;
                for model in backups {
                    if self
                        .model_capabilities
                        .get(model)
                        .is_some_and(|caps| !needs.supported_by(caps))
                    {
                        continue;
                    }
                    let limit = self.effective_request_max_prompt_tokens(None, model);
                    if limit > 0
                        && estimate
                            .get_or_insert_with(|| estimate_json_prompt(body, &self.est_costs))
                            .is_some_and(|n| n >= limit)
                    {
                        continue;
                    }
                    targets.push(model);
                }
            }
        }
        let mut switches = 0u32;
        for (i, &model) in targets.iter().enumerate() {
            let mut req = original.clone();
            req.has_backup = i + 1 < targets.len();
            // 明确配置的备用全部不兼容时直接交付主模型的容量错误。
            req.retry_capacity_on_same_model = !req.has_backup && (i > 0 || backups.is_empty());
            if i > 0 {
                let mut body = original.json.expect("validated fallback body").clone();
                body["model"] = model.into();
                if let Some(&cap) = self.empty_shell_pre_clamp_max_tokens.get(model) {
                    if body["max_tokens"].as_u64().is_some_and(|n| n > cap) {
                        body["max_tokens"] = cap.into();
                    }
                }
                req.body = serde_json::to_vec(&body).expect("valid JSON").into();
                req.summary = body_summary(&Some(body));
                req.model = model;
                switches += 1;
                crate::metrics::failovers().inc();
                tracing::warn!(
                    client_req_id = original.id,
                    primary = original.model,
                    target = model,
                    "切换备用模型"
                );
            }
            let mut resp = self.run_attempts(&mut req, timeout, attempts).await?;
            let headers = resp.headers_mut();
            headers.remove("x-proxy-model");
            headers.remove("x-proxy-failover");
            if !backups.is_empty() {
                if let Ok(value) = model.parse() {
                    headers.insert("x-proxy-model", value);
                }
                headers.insert("x-proxy-failover", switches.into());
            }
            if resp.extensions().get::<ModelUnavailable>().is_none()
                || *attempts > self.retry_config.max_retries
                || !req.has_backup
            {
                return Ok(resp);
            }
        }
        unreachable!("the final target always returns a response")
    }

    async fn acquire_key(&self, model: &str, tried: &mut Vec<u64>) -> Option<InFlightGuard> {
        // 只在新一轮上游尝试时允许复用旧密钥，令牌饥饿时不反复等待同一个桶。
        for switch in 0..=self.retry_config.max_key_switches {
            let selected = self.key_pool.acquire_for(model, tried).await;
            let handle = match selected {
                Some(h) => h,
                None if switch == 0 && !tried.is_empty() => {
                    tried.clear();
                    self.key_pool.acquire_for(model, tried).await?
                }
                None => return None,
            };
            let guard = InFlightGuard::new(handle);
            tried.push(guard.0.identity());
            if guard.0.try_consume_for(model, self.token_wait_ms).await {
                return Some(guard);
            }
            self.metrics.inc_key_switch_token_starvation();
        }
        None
    }

    async fn run_attempts(
        &self,
        req: &mut Request<'_>,
        timeout: u64,
        current_attempt: &mut u32,
    ) -> Result<warp::reply::Response, Rejection> {
        let label = self.metrics_model(req.model);
        if req.url.ends_with("/v1/chat/completions")
            && self
                .retired
                .lock()
                .await
                .get(req.model)
                .is_some_and(|at| at.elapsed() < Duration::from_secs(300))
        {
            let mut gone = failure(
                StatusCode::GONE,
                "model_retired",
                "Model retired. Update the configured model or alias.",
                req.id,
                None,
            );
            gone.extensions_mut().insert(ModelUnavailable);
            return Ok(gone);
        }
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
        let mut tried = Vec::new();
        let mut shells = 0;
        let mut network_retried = false;
        for attempt in *current_attempt..=self.retry_config.max_retries {
            let last = attempt == self.retry_config.max_retries;
            let Some(guard) = self.acquire_key(req.model, &mut tried).await else {
                let mut unavailable = failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "no_available_keys",
                    "No available API keys",
                    req.id,
                    self.key_pool.retry_after(req.model).await,
                );
                if req.has_backup && self.key_pool.all_active_blocked_for(req.model).await {
                    unavailable.extensions_mut().insert(ModelUnavailable);
                }
                return Ok(unavailable);
            };
            *current_attempt = attempt.saturating_add(1);
            if attempt > 0 {
                self.metrics.inc_retry_attempt_failure();
            }
            let result = self
                .process_upstream_attempt(&guard.0, req, last, attempt)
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
                    let idle =
                        (req.streaming && timeout != 0).then(|| Duration::from_secs(timeout));
                    return Ok(
                        resp.map(|body| lifecycle::guard_body(body, guard, slot, idle, req.start))
                    );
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
                    let (e, category, kind, retry) = match err {
                        AttemptError::Network(e) => {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn fallback_capabilities_are_selective_and_default_to_allowed() {
        for (field, body) in [
            (
                "tools",
                json!({"messages":[{"role":"tool","content":"result"}]}),
            ),
            (
                "tools",
                json!({"messages":[{"role":"assistant","tool_calls":[{}]}]}),
            ),
            (
                "images",
                json!({"messages":[{"content":[{"type":"image_url"}]}]}),
            ),
            (
                "audio",
                json!({"messages":[{"content":[{"type":"input_audio"}]}]}),
            ),
            ("streaming", json!({"stream":true})),
            (
                "structured_output",
                json!({"response_format":{"type":"json_schema"}}),
            ),
        ] {
            let needs = Requirements::from_body(&body);
            let caps = toml::from_str(&format!("{field}=false")).unwrap();
            assert!(!needs.supported_by(&caps), "{field}");
            assert!(needs.supported_by(&Default::default()));
            assert!(Requirements::from_body(&json!({"messages":[]})).supported_by(&caps));
        }
        assert!(toml::from_str::<crate::ModelCapabilities>("tool=false").is_err());
    }
}
