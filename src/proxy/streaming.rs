use super::*;
/// 从上游 `usage` 对象提取的 token 用量。任一分量在省略时（如最终 chunk 之前的
/// 流式 chunk，或无 usage 响应）都可能为 `None`。
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Usage {
    pub(super) prompt: Option<u64>,
    pub(super) completion: Option<u64>,
    pub(super) total: Option<u64>,
}

/// 从解析后的 JSON 值中提取 `Usage`。当无 `usage` 对象时返回 `None`，使调用
/// 方得以保留其看到的最近一个。
pub(super) fn parse_usage(v: &serde_json::Value) -> Option<Usage> {
    let u = v.get("usage")?;
    Some(Usage {
        prompt: u
            .get("prompt_tokens")
            .and_then(|x| x.as_i64())
            .map(|x| x.max(0) as u64),
        completion: u
            .get("completion_tokens")
            .and_then(|x| x.as_i64())
            .map(|x| x.max(0) as u64),
        total: u
            .get("total_tokens")
            .and_then(|x| x.as_i64())
            .map(|x| x.max(0) as u64),
    })
}

/// 只改写完整的 SSE 行，跨块字节和无法解析的行原样保留。
pub(super) struct CoerceSseTap<S> {
    pub(super) inner: S,
    pub(super) lines: crate::protocol::Lines,
}

impl<S> CoerceSseTap<S> {
    pub(super) fn feed(&mut self, chunk: &Bytes) -> Bytes {
        let mut out = Vec::new();
        self.lines.feed(chunk, |line, complete| {
            if complete && line.starts_with(b"data:") && line.windows(6).any(|w| w == b"\"code\"") {
                out.extend_from_slice(&coerce_sse_chunk(&Bytes::copy_from_slice(line)));
            } else {
                out.extend_from_slice(line);
            }
        });
        out.into()
    }

    pub(super) fn flush_trailing(&mut self) -> Option<Bytes> {
        self.lines.finish().map(|line| coerce_sse_chunk(&line))
    }
}

impl<S> Stream for CoerceSseTap<S>
where
    S: Stream<Item = Result<Bytes, std::io::Error>> + Unpin + Send,
{
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::pin::Pin;
        // 单次 poll：每个分支都直接 return，因此不需要外层 loop——上游流每个
        // wake 对应一次 poll_next，我们的状态推进只在「拿到一个 chunk / 流结束」
        // 这两个事件上发生，无需自旋。
        match Pin::new(&mut self.inner).poll_next(cx) {
            std::task::Poll::Ready(None) => {
                // 上游流结束：把 carry 里尾残行强转放行（若有）。
                if let Some(b) = self.flush_trailing() {
                    return std::task::Poll::Ready(Some(Ok(b)));
                }
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Ready(Some(Err(e))) => std::task::Poll::Ready(Some(Err(e))),
            std::task::Poll::Ready(Some(Ok(chunk))) => {
                let out = self.feed(&chunk);
                std::task::Poll::Ready(Some(Ok(out)))
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// HTTP 成功、传输结束和模型结束是三件事。仅在 SSE 流销毁时记一次。
#[derive(Debug, PartialEq, Eq)]
pub(super) enum SseOutcome {
    Interrupted,
    Unconfirmed,
    Completed,
    UpstreamError,
}

pub(super) struct StreamTiming {
    pub(super) model: String,
    pub(super) start: std::time::Instant,
    pub(super) sent: std::time::Instant,
    pub(super) saw_text: bool,
    pub(super) saw_tool: bool,
}

impl<S> Drop for UsageTap<S> {
    fn drop(&mut self) {
        if let Some(outcome) = &self.sse {
            let name = match outcome {
                SseOutcome::Interrupted => "interrupted",
                SseOutcome::Unconfirmed => "unconfirmed",
                SseOutcome::Completed => "completed",
                SseOutcome::UpstreamError => "upstream_error",
            };
            self.metrics.event(name);
            if let Some(timing) = &self.timing {
                self.metrics
                    .models
                    .record(&timing.model, Event::End(timing.sent.elapsed(), name));
            }
        }
    }
}

/// 一个流包装器，扫描每个转发的 chunk 中的 `usage`（处理 SSE `data:` 行
/// 和裸 JSON，带一个 carry 缓冲以应对跨 chunk 拆分的行），并在上游流结束后把
/// 最近一次 usage 记到面板计数器。
///
/// 它还嗅探流上的*空* `choices` 数组。回顾：cc-switch 把上游 ChatCompletions
/// body 翻译回 Anthropic 格式，其非流式转换器 `openai_to_anthropic` 在 body 解析
/// 为 `{"choices": [], ...}` 时硬报错 "格式转换错误: Empty choices array"
///（对 Claude Code 客户端体现为 422）——这发生在 cc-switch 聚合到的、一个走
/// genuine OpenAI/NVIDIA usage-only 最终 SSE chunk
/// `data: {"choices":[],"usage":{...}}` 上，或一个 body 确实带 `choices: []` 的
/// 非流式 200 上。我们在此看不见 cc-switch，但当上游流上确实带一个空 `choices`
/// 数组的 JSON 对象时，把它（连同状态）记下，可在生产中精准定位触发源，而非猜测。
///
/// 该诊断只读（绝不改动流），并有 guard 守卫：仅当确解析出带 `choices: []` 的
/// JSON 对象、且之后从未见过非空 `choices` 时才触发；text/plain body、SSE
/// `[DONE]`、以及我们无法解析的 chunk 都保持安静，于是该警告不会在每个非流式
/// 或非 JSON 响应上误报。
pub(super) struct UsageTap<S> {
    pub(super) inner: S,
    pub(super) metrics: Arc<Metrics>,
    pub(super) lines: crate::protocol::Lines,
    pub(super) sse: Option<SseOutcome>,
    pub(super) timing: Option<StreamTiming>,
    pub(super) usage: Option<Usage>,
    /// 本流上是否出现过带非空 `choices` 数组的已解析 JSON 对象？是则在流结束
    /// 时响应有真实内容，不需警告。
    pub(super) saw_choices: bool,
    /// 是否出现过带*空* `choices: []` 数组的已解析 JSON 对象？
    pub(super) saw_empty_choices: bool,
    /// 是否成功解析过任意 JSON 对象？守护流结束诊断：一个 text/plain body 或无
    /// 法解析的 chunk 不应被误判为带空 choices 的 JSON 响应。
    pub(super) saw_any_json: bool,
    /// 本 tap 包装的上游响应状态，用于日志行。
    pub(super) status: Option<u16>,
    pub(super) client_req_id: String,
}

impl<S> UsageTap<S>
where
    S: Stream<Item = Result<Bytes, std::io::Error>> + Unpin + Send,
{
    pub(super) fn feed(&mut self, chunk: &Bytes) {
        let mut lines = std::mem::take(&mut self.lines);
        lines.feed(chunk, |line, complete| {
            if complete {
                if let Ok(text) = std::str::from_utf8(line) {
                    self.classify_json_line(text);
                }
            }
        });
        self.lines = lines;
    }

    /// 把单行（带或不带尾换行）作为 JSON payload 解析，剥离 SSE `data:` 前缀。
    /// `feed`（处理完整行）与 `flush_trailing`（处理从未收到换行的最终行，如
    /// 一个单行非流式 ChatCompletions body）都用它。一个单独的裸 JSON 对象——
    /// 无 `data:` 前缀、无 SSE 框架——正是非流式 OpenAI 响应的样子，因此此处不
    /// 要求 SSE 框架。
    fn classify_json_line(&mut self, line: &str) {
        use crate::protocol::{frame, Frame};
        let v = match frame(line) {
            Frame::Done => {
                if matches!(self.sse, Some(SseOutcome::Interrupted)) {
                    self.sse = Some(SseOutcome::Completed);
                }
                return;
            }
            Frame::Error => {
                if self.sse.is_some() {
                    self.sse = Some(SseOutcome::UpstreamError);
                }
                return;
            }
            Frame::Json(value) => value,
            Frame::Ignore => return,
        };
        if let Some(t) = &mut self.timing {
            for ch in v["choices"].as_array().into_iter().flatten() {
                if !t.saw_text
                    && ch["delta"]["content"]
                        .as_str()
                        .is_some_and(|text| !text.is_empty())
                {
                    t.saw_text = true;
                    self.metrics.observe_first_text(t.start.elapsed());
                    self.metrics
                        .models
                        .record(&t.model, Event::Text(t.sent.elapsed()));
                }
                if !t.saw_tool
                    && ch["delta"]["tool_calls"]
                        .as_array()
                        .is_some_and(|a| !a.is_empty())
                {
                    t.saw_tool = true;
                    self.metrics
                        .models
                        .record(&t.model, Event::Tool(t.sent.elapsed()));
                }
            }
        }
        if let Some(u) = parse_usage(&v) {
            self.usage = Some(u);
        }
        // 记录我们至少解析出过任意 JSON 对象，使流结束诊断能区分"我们从未解析
        // 出 JSON"（text/plain 或解析失败——非我们关注）与"我们解析出 JSON 但它
        // 从未带非空 choices 数组"（cc-switch 422 触发源）。
        self.saw_any_json = true;
        if let Some(choices) = v.get("choices") {
            match choices.as_array() {
                Some(arr) if !arr.is_empty() => self.saw_choices = true,
                Some(_) => self.saw_empty_choices = true,
                None => {}
            }
        }
    }

    /// 流结束时把 `carry` 中剩余的排干。非流式 OpenAI 响应是单个无尾换行的
    /// JSON 对象；若从不 flush 它，`saw_choices` 会一直 false，诊断会每个非流
    /// 式请求都误报。
    pub(super) fn flush_trailing(&mut self) {
        if let Some(line) = self.lines.finish() {
            if let Ok(text) = std::str::from_utf8(&line) {
                self.classify_json_line(text);
            }
        }
    }
}

impl<S> Stream for UsageTap<S>
where
    S: Stream<Item = Result<Bytes, std::io::Error>> + Unpin + Send,
{
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let me = self.get_mut();
        match Pin::new(&mut me.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                me.feed(&chunk);
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => {
                // 排干从未获得 '\n' 的任何尾部行。非流式 OpenAI 响应是单个无
                // 尾换行的 JSON 对象；不 flush 它会一直留在 `carry` 未读，使
                // 空 choices 诊断误报。
                me.flush_trailing();
                if matches!(me.sse, Some(SseOutcome::Interrupted)) {
                    me.sse = Some(SseOutcome::Unconfirmed);
                }
                if let Some(u) = me.usage.take() {
                    me.metrics.record_usage(u.prompt, u.completion, u.total);
                }
                // 空 choices 诊断：仅在我们解析出带空 `choices: []` 数组、且此
                // 后从未见过非空数组的 JSON 对象时才 warn。要求 `saw_empty_choices`
                //（而非仅 `!saw_choices`）使 text/plain body、单行非流式响应、
                // 以及我们解析失败的 chunk 不误报——它们本就没有空 choices 的
                // JSON 可言。
                if let Some(status) = me.status {
                    if me.saw_empty_choices && !me.saw_choices {
                        warn!(
                            client_req_id = %me.client_req_id,
                            status = status,
                            "上游 2xx 返回空 choices 数组 —— cc-switch 可能在把它翻译成 Anthropic 时硬报错 (格式转换错误: Empty \
                             choices array → 422)"
                        );
                    }
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}
const EMPTY_CHOICES_PEEK_BYTES: usize = 64 * 1024;
impl Proxy {
    pub(super) async fn handle_passthrough_stream(
        &self,
        resp: reqwest::Response,
        resp_headers: Vec<(String, Vec<u8>)>,
        status: warp::http::StatusCode,
        client_req_id: &str,
        timing: Option<StreamTiming>,
    ) -> Result<warp::reply::Response, Rejection> {
        let upstream = resp.bytes_stream();
        // 先把上游 reqwest 错误映射为 std::io::Error，再用 CoerceSseTap 包住：把跨
        // chunk 边界拆分的 `data:` 行重拼后强转数值 `error.code` 为字符串（治愈原逐-chunk
        // coerce_sse_chunk 的盲区）。再由下游 UsageTap 计 usage / 诊断。两层 tap 正交。
        let upstream = upstream.map(|r| {
            r.map_err(|e| {
                let e = e.without_url();
                warn!("透传流读取错误: {}", e);
                std::io::Error::other(e.to_string())
            })
        });
        let forwarded: Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send + Sync>> =
            if timing.is_some() {
                Box::pin(CoerceSseTap {
                    inner: upstream,
                    lines: Default::default(),
                })
            } else {
                Box::pin(upstream)
            };
        let tapped: Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send + Sync>> =
            Box::pin(UsageTap {
                inner: forwarded,
                metrics: self.metrics.clone(),
                lines: Default::default(),
                sse: timing.is_some().then_some(SseOutcome::Interrupted),
                timing,
                usage: None,
                saw_choices: false,
                saw_empty_choices: false,
                saw_any_json: false,
                status: Some(status.as_u16()),
                client_req_id: client_req_id.to_string(),
            });

        let mut response_builder = warp::http::Response::builder().status(status);
        apply_forwarded_response_headers(&mut response_builder, resp_headers, false);
        let body = warp::reply::stream(tapped).into_response().into_body();
        Ok(response_builder.body(body).unwrap_or_else(|_| {
            warp::http::Response::builder()
                .status(status)
                .body(Default::default())
                .unwrap()
        }))
    }
    pub(super) async fn non_stream(
        &self,
        resp: reqwest::Response,
        resp_headers: Vec<(String, Vec<u8>)>,
        status: warp::http::StatusCode,
        client_req_id: &str,
    ) -> Result<warp::reply::Response, AttemptError> {
        let mut upstream = resp.bytes_stream();
        let mut buf: Vec<u8> = Vec::new();

        while let Some(chunk_res) = upstream.next().await {
            // 尚未发送响应头，读取失败可安全地返回 502。
            let chunk = chunk_res.map_err(|e| AttemptError::BodyRead(e.without_url()))?;
            buf.extend_from_slice(&chunk);
            // JSON 对象一定以 `}` 结尾——仅当缓冲尾部出现 `}` 时才尝试整段解析，
            // 否则继续读。此前每个 chunk 都对至多 64 KiB 的缓冲做一次全解析，
            // 慢速流上退化为 O(n²)。
            if !matches!(
                buf.iter().rev().find(|b| !b.is_ascii_whitespace()),
                Some(b'}')
            ) {
                if buf.len() >= EMPTY_CHOICES_PEEK_BYTES {
                    // 真正大的非流式 body：不再继续缓冲，流式透传。
                    break;
                }
                continue;
            }
            // 仅当缓冲是合法 UTF-8 时才尝试 JSON 解析。一个 gzipped / 二进制
            // body 在此失败并直接落到透传。
            let candidate = match std::str::from_utf8(&buf) {
                Ok(s) => s,
                Err(_) => break,
            };
            let parsed = serde_json::from_str::<serde_json::Value>(candidate);
            if let Ok(v) = &parsed {
                if let Some(arr) = v.get("choices").and_then(|c| c.as_array()) {
                    if arr.is_empty() {
                        self.metrics.event("empty_choices");
                        return Ok(dispatch::failure(
                            StatusCode::BAD_GATEWAY,
                            "empty_choices",
                            "Upstream returned no choices",
                            client_req_id,
                            None,
                        ));
                    }
                    // 非空 choices：普通完成。停止 peek，把已读前缀 + 剩余部分透传。
                    break;
                }
                // 解析出 JSON 但无 `choices` 键：非我们的情形（按上游契约 2xx
                // ChatCompletions body 总有该键），故落入流式。把前缀切片掉没必要——
                // 我们转发读到的确切字节。
                break;
            }
            if buf.len() >= EMPTY_CHOICES_PEEK_BYTES {
                // 真正大的非流式 body（除非 JSON 巨大否则非压缩所致）：不再继续缓冲，
                // 流式透传。空 choices body 不可能这么大。
                break;
            }
        }

        // 普通 JSON / 二进制块直接交付，不等待 SSE 换行。
        let prefix = Bytes::from(buf);
        let req_id_owned = client_req_id.to_string();
        let rest_mapped = upstream.map(move |r| {
            r.map_err(|e| {
                let e = e.without_url();
                warn!(client_req_id = %req_id_owned, "透传流读取错误: {}", e);
                std::io::Error::other(e.to_string())
            })
        });
        let prefixed: Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send + Sync>> = {
            let head = futures_util::stream::iter(vec![Ok(prefix)]);
            Box::pin(head.chain(rest_mapped))
        };
        let tapped: Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send + Sync>> =
            Box::pin(UsageTap {
                inner: prefixed,
                metrics: self.metrics.clone(),
                lines: Default::default(),
                sse: None,
                timing: None,
                usage: None,
                saw_choices: false,
                saw_empty_choices: false,
                saw_any_json: false,
                status: Some(status.as_u16()),
                client_req_id: client_req_id.to_string(),
            });

        let mut response_builder = warp::http::Response::builder().status(status);
        apply_forwarded_response_headers(&mut response_builder, resp_headers, false);
        // 响应现为已知长度、带缓冲前缀的流；我们略去 Content-Length（用 chunked）
        // 以保持字节忠实、而无需为前缀 + 动态剩余重算它。
        //
        let body = warp::reply::stream(tapped).into_response().into_body();
        let resp = response_builder.body(body).unwrap_or_else(|_| {
            warp::http::Response::builder()
                .status(status)
                .body(Default::default())
                .unwrap()
        });
        Ok(resp)
    }
}
