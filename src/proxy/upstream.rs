use super::*;
impl Proxy {
    /// 一次上游尝试只负责发出请求和分类，是否再次调度由 dispatch 统一控制。
    pub(super) async fn process_upstream_attempt(
        &self,
        key_handle: &KeyStateHandle,
        req: &dispatch::Request<'_>,
        allow_transient: bool,
        attempt: u32,
    ) -> Result<AttemptResponse, AttemptError> {
        let (method, url, headers, request_body) = (req.method, req.url, req.headers, &req.body);
        let (is_streaming, model, body_summary, client_req_id, request_body_is_json) = (
            req.streaming,
            req.model,
            req.summary.as_str(),
            req.id,
            req.is_json,
        );
        let key_str = key_handle.key().await;
        // 稳定句柄身份（与重试排除集合一致）；此前误取了引用参数的栈地址，
        // 该值随调用变化、与任何 key 都不对应。
        let key_hash = key_handle.identity();
        debug!(
            client_req_id = %client_req_id,
            attempt = attempt,
            key = %mask_key(&key_str),
            key_hash = key_hash,
            body_summary = %body_summary,
            "上游尝试开始"
        );
        // 路由、诊断和日志始终使用无查询串的 URL。
        let request_url = if req.query.is_empty() {
            std::borrow::Cow::Borrowed(url)
        } else {
            std::borrow::Cow::Owned(format!("{url}?{}", req.query))
        };
        let req_builder = self.build_upstream_request(
            &request_url,
            method,
            headers,
            request_body,
            &key_str,
            is_streaming,
            request_body_is_json,
        );
        let label = self.metrics_model(model);
        let sent = std::time::Instant::now();
        key_handle.dispatched().await;
        if key_handle.revoked() {
            return Ok(AttemptResponse::Done(dispatch::failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "key_removed",
                "Key removed before dispatch",
                client_req_id,
                Some(1),
            )));
        }
        let send = req_builder.send();

        let seconds = self.timeout.response_headers_seconds;
        let resp = if seconds > 0 {
            let limit = Duration::from_secs(seconds);
            match tokio::time::timeout(limit, send).await {
                Ok(result) => result,
                Err(_) => {
                    self.metrics.event("model_timeout");
                    let response = dispatch::failure(
                        StatusCode::GATEWAY_TIMEOUT,
                        "model_timeout",
                        "Model did not return headers in time",
                        client_req_id,
                        None,
                    );
                    self.metrics.models.record(label, Event::NoHeaders);
                    return Ok(AttemptResponse::Done(response));
                }
            }
        } else {
            send.await
        }
        .map_err(|err| {
            self.metrics.models.record(label, Event::NoHeaders);
            AttemptError::Network(err.without_url(), sent.elapsed())
        })?;
        self.metrics.models.record(
            label,
            Event::Headers(sent.elapsed(), resp.status().is_success()),
        );

        self.network_breaker.record_success();
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(req_header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        debug!(
            client_req_id = %client_req_id,
            attempt = attempt,
            status = %status,
            content_type = %content_type,
            url = %url,
            "上游响应"
        );

        let is_sse = content_type
            .split(';')
            .next()
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"));

        // 在消费 body 前克隆 headers
        let resp_headers: Vec<(String, Vec<u8>)> = resp
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_string(), v.as_bytes().to_vec()))
            .collect();

        if status.is_success() {
            let response = if is_sse || !url.ends_with("/v1/chat/completions") {
                self.handle_passthrough_stream(
                    resp,
                    resp_headers,
                    status,
                    client_req_id,
                    is_sse.then(|| StreamTiming {
                        model: label.to_owned(),
                        start: req.start,
                        sent,
                        saw_text: false,
                        saw_tool: false,
                    }),
                )
                .await
                .map_err(AttemptError::Fatal)?
            } else {
                self.non_stream(resp, resp_headers, status, client_req_id)
                    .await?
            };
            return Ok(AttemptResponse::Done(response));
        }
        let retry_after = resp
            .headers()
            .get(req_header::RETRY_AFTER)
            .and_then(|h| h.to_str().ok())
            .and_then(parse_retry_after);
        let wait = retry_after
            .filter(|_| matches!(status.as_u16(), 401 | 403 | 429) || status.is_server_error());
        let cooldown = wait.is_some() || matches!(status.as_u16(), 403 | 429);

        if status == StatusCode::TOO_MANY_REQUESTS {
            self.metrics.event("rate_limited");
            self.key_pool.rate_limited(&key_str, wait).await;
        } else if cooldown {
            warn!(key = %mask_key(&key_str), %status, retry_after = ?wait, "上游错误，冷却密钥");
            self.key_pool.mark_bad(&key_str, wait).await;
        }
        let mut body = Vec::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(chunk) if body.len() + chunk.len() <= 2 * 1024 * 1024 => {
                    body.extend_from_slice(&chunk)
                }
                Err(e) if !cooldown && retry_after.is_none() => {
                    return Err(AttemptError::BodyRead(e.without_url()))
                }
                _ => {
                    // 不透传截断内容，保留上游状态及等待时间，不触发重放。
                    self.metrics.event("body_read");
                    return Ok(AttemptResponse::Done(dispatch::failure(
                        status,
                        "upstream_error_body",
                        "Upstream error body incomplete or too large",
                        client_req_id,
                        retry_after,
                    )));
                }
            }
        }
        let body_bytes = Bytes::from(body);
        let classification = crate::catalog::classify(status, &body_bytes);
        if classification == "degraded" {
            self.metrics.models.record(label, Event::Degraded);
        }
        if classification == "retired" && url.ends_with("/v1/chat/completions") && !model.is_empty()
        {
            let mut retired = self.retired.lock().await;
            retired.retain(|_, at| at.elapsed() < Duration::from_secs(300));
            if retired.len() < 1024 && model.len() <= 256 {
                retired.insert(model.to_owned(), std::time::Instant::now());
            }
        }
        if wait.is_none() && status == StatusCode::UNAUTHORIZED {
            self.key_pool
                .mark_failure(&key_str, self.retry_config.auth_fail_threshold)
                .await;
        } else if wait.is_none()
            && allow_transient
            && !resp_headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("retry-after"))
            && matches!(status.as_u16(), 500 | 502)
        {
            return Ok(AttemptResponse::Retry);
        } else if wait.is_none()
            && status == StatusCode::FORBIDDEN
            && std::str::from_utf8(&body_bytes)
                .is_ok_and(|body| body.contains("Authorization failed"))
        {
            self.metrics.event("auth_cooldown");
        }

        // ── 结构化失败日志（failure.log JSONL）──────────────────────────
        // 单一 hook 覆盖所有非 2xx 上游结果。我们要浮现的诊断要点：status、model
        //（在存在时）、脱敏 key、上游 URL、重试尝试，以及一个短 body 节选——让我们
        // 能分类 NVIDIA 的 "Function 'uuid': Not found for account 'xxxx'" 404、
        // 限流 JSON、或空 / 错误 body。
        if !status.is_success() {
            let body_excerpt = {
                let s = std::str::from_utf8(&body_bytes).unwrap_or("");
                // 取前 512 字符；body 是短错误 JSON。
                s.chars().take(512).collect::<String>()
            };
            let (function_id, account_id) =
                failure_log::extract_nvidia_function_detail(&body_excerpt);
            let category = if status.is_client_error() {
                "upstream_4xx"
            } else if status.is_server_error() {
                "upstream_5xx"
            } else {
                "upstream_other"
            };
            // detail：当存在 function_id / account_id 时纳入，使 jq 查询可按它们分组
            // 而无需重新解析 body。
            let detail = if !function_id.is_empty() || !account_id.is_empty() {
                format!("function_id={} account_id={}", function_id, account_id)
            } else {
                String::new()
            };
            // endpoint = 上游 URL 的 path 部分（在 base_url 之后）
            let endpoint = url
                .find("//")
                .and_then(|i| url[i + 2..].find('/').map(|j| i + 2 + j))
                .map(|i| &url[i..])
                .unwrap_or(url);
            // 降噪：`/v1/props` 是某些客户端的周期性探活/属性查询路径，上游
            // NVIDIA 没有该端点、恒返回 404 "404 page not found"。这类记录曾占
            // failure.log 的 99.5%，把真实故障信号完全淹没。404 + /v1/props 不
            // 写 failure.log（响应仍照常透传给客户端）。
            let is_props_probe_404 = status.as_u16() == 404 && endpoint == "/v1/props";
            if !is_props_probe_404 {
                failure_log::write_failure(
                    method.as_str(),
                    endpoint,
                    url,
                    model,
                    &key_str,
                    Some(status.as_u16()),
                    category,
                    &detail,
                    &body_excerpt,
                    body_summary,
                    attempt,
                    None,
                    next_req_id(),
                    client_req_id,
                    None,
                );
            }
        }

        // 把数值型 `error.code` 规范成字符串。NVIDIA 返回
        // {"error":{"code":503,...}}（数字），但 OpenAI 的 schema 与 Cursor 这类 Go
        // 客户端期望 `code` 为字符串。无条件应用到每个缓冲 body——无 `code` 字段的
        // 成功响应为 no-op。
        let final_body = coerce_json_body(&body_bytes);

        let mut response_builder = warp::http::Response::builder().status(status);
        // body 经 `coerce_json_body` 重序列化——剥 content-encoding（防止改写后
        // 的明文体带着上游的 gzip 标记），并与流式路径共享同一套剥离规则。
        apply_forwarded_response_headers(&mut response_builder, resp_headers, true);

        let body = Into::into(final_body);
        let resp = response_builder.body(body).unwrap_or_else(|_| {
            dispatch::failure(
                StatusCode::BAD_GATEWAY,
                "bad_gateway",
                "Invalid upstream response",
                client_req_id,
                None,
            )
        });
        Ok(AttemptResponse::Done(resp))
    }
}
