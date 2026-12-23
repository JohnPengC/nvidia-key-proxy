use crate::model_health::Event;
use bytes::Bytes;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

use std::time::Duration;
use tokio::sync::Mutex;

use tracing::{debug, warn};
use warp::{self, Rejection, Reply};

use crate::failure_log;
use crate::key_pool::{mask_key, KeyPool, KeyStateHandle};
use crate::metrics::Metrics;
use futures_util::{Stream, StreamExt};
use reqwest::header::{self as req_header, HeaderValue as ReqHeaderValue};
use std::collections::HashMap;
use std::pin::Pin;
use std::task::{Context, Poll};
use warp::http::StatusCode;

/// 进程级单调计数器，用于为每次失败生成 `req_id`。
/// 单调递增、永不复位——为同一逻辑客户端请求的重试链提供稳定关联 id
///（同一请求的每次重试都会拿到下一个计数器值，因此它们在排序时会排在一起）。
static REQ_COUNTER: AtomicU64 = AtomicU64::new(0);

fn next_req_id() -> u64 {
    REQ_COUNTER.fetch_add(1, Ordering::Relaxed)
}

/// 解析 `Retry-After` 头的值（RFC 7231 §7.1.3）。接受三种语法，按下列回退：
///
/// 1. 整数 delta-seconds（`120`）。
/// 2. 小数 delta-seconds（`120.5`）——向上取整，保守地多冷却一秒而非少冷却。
/// 3. HTTP-date / IMF-fixdate（`Sun, 06 Nov 1994 08:49:37 GMT`）——与**本机
///    当前 UTC 时钟**的差；过去/无法解析返回 `None`，让调用方按"无 Retry-After"
///    处理（由调用方各自的默认冷却兜底）。
///
/// 都解析不到返回 `None`。任何已解析出的秒数至少为 1（即便 delta 为 0 或 date
/// 恰为现在）：上游既然给了 `Retry-After`，就是想叫我们别立刻再打——把它当
/// `0` 冷却还不如没这条头。
pub(crate) fn parse_retry_after(s: &str) -> Option<u64> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    // 1) 纯整数。
    if let Ok(secs) = s.parse::<u64>() {
        return Some(secs.max(1));
    }
    // 2) 小数秒——向上取整。
    if let Ok(secs_f) = s.parse::<f64>() {
        if secs_f.is_finite() && secs_f > 0.0 {
            return Some((secs_f.ceil() as u64).max(1));
        }
        return None;
    }
    // 3) Standard HTTP date, including legacy HTTP formats.
    if let Ok(dt) = httpdate::parse_http_date(s) {
        if let Ok(dur) = dt.duration_since(std::time::SystemTime::now()) {
            return Some((dur.as_secs_f64().ceil() as u64).max(1));
        }
        return None;
    }
    None
}

mod activity;
mod compatibility;
mod dispatch;
mod lifecycle;
mod streaming;
mod upstream;
use lifecycle::InFlightGuard;
use streaming::*;
struct NetworkBreaker {
    /// 连续网络错误计数（跨 key、跨请求累积；成功清零）。
    errors: AtomicU64,
    /// 熔断截止时间的 unix 秒数（0 = 关）。每次网络错误刷新。
    open_until: AtomicI64,
    /// 熔断阈值：连续 N 次网络错误后打开。0 = 禁用熔断。
    threshold: u64,
    /// 熔断打开的滚动窗口（秒）。每次网络错误刷新截止时间。
    window_secs: u64,
}

impl NetworkBreaker {
    fn new(threshold: u64, window_secs: u64) -> Self {
        Self {
            errors: AtomicU64::new(0),
            open_until: AtomicI64::new(0),
            threshold,
            window_secs,
        }
    }

    /// 熔断是否打开。计数达阈值且未过截止时间。
    fn is_open(&self) -> bool {
        if self.threshold == 0 {
            return false;
        }
        self.errors.load(Ordering::Relaxed) >= self.threshold && {
            let until = self.open_until.load(Ordering::Relaxed);
            until > 0 && until > time::OffsetDateTime::now_utc().unix_timestamp()
        }
    }

    /// 熔断打开时剩余的秒数（供 `Retry-After`）。至少 1。
    fn retry_after_secs(&self) -> u64 {
        let until = self.open_until.load(Ordering::Relaxed);
        (until - time::OffsetDateTime::now_utc().unix_timestamp()).max(0) as u64
    }

    /// 记录一次网络错误：计数 +1、刷新滚动窗口。
    fn record_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        self.open_until.store(
            time::OffsetDateTime::now_utc().unix_timestamp() + self.window_secs as i64,
            Ordering::Relaxed,
        );
    }

    /// 记录一次上游成功：计数清零、窗口关闭。成功是网络恢复的最强信号。
    fn record_success(&self) {
        self.errors.store(0, Ordering::Relaxed);
        self.open_until.store(0, Ordering::Relaxed);
    }
}

/// 限制模型标签长度，全进程另有基数上限。
const METRICS_MODEL_MAX_LEN: usize = 64;
const METRICS_UNKNOWN_MODEL: &str = "_unknown";

/// Proxy 负责从池中取一个 key，把请求转发给 NVIDIA API。
#[derive(Clone)]
pub struct Proxy {
    base_url: String,
    key_pool: Arc<KeyPool>,
    metrics: Arc<Metrics>,
    client: reqwest::Client,
    retry_config: crate::config::RetryConfig,
    token_wait_ms: u64,
    models_cache: Arc<Mutex<Option<(serde_json::Value, std::time::Instant)>>>,
    inject_stream_usage: bool,
    retired: Arc<Mutex<HashMap<String, std::time::Instant>>>,
    retry_jitter_ms: u64,
    network_breaker: std::sync::Arc<NetworkBreaker>,
    per_key_network_breakers: Arc<tokio::sync::RwLock<HashMap<String, NetworkBreaker>>>,

    timeout: crate::Timeout,
    active: activity::Registry,
    limit: Option<Arc<tokio::sync::Semaphore>>,
}

/// 单次尝试只返回结果，由 dispatch 统一决定下一次尝试与退避。
enum AttemptResponse {
    Done(warp::reply::Response),
    Retry,
}
/// 单次上游尝试中可能发生的错误。
#[derive(Debug)]
enum AttemptError {
    Network(reqwest::Error, Duration),
    BodyRead(reqwest::Error),
    /// 不可重试的 rejection，应原样返回给 client。
    Fatal(Rejection),
}
impl warp::reject::Reject for AttemptError {}

/// 把 JSON 值里任何数值型的 `code` 字段递归地强转为字符串。NVIDIA 返回
/// `{"error":{"code":503,...}}`，其中 `code` 是数字，但 OpenAI 的 schema
///（以及 Cursor 这类 Go 客户端）期望 `code` 是字符串。本函数原地遍历对象与
/// 数组。
fn coerce_error_code_json(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::Object(map) => {
            if let Some(code) = map.get_mut("code") {
                if code.is_i64() || code.is_u64() {
                    let n = code.as_i64().or_else(|| code.as_u64().map(|x| x as i64));
                    if let Some(n) = n {
                        *code = serde_json::Value::String(n.to_string());
                    } else if let Some(f) = code.as_f64() {
                        *code = serde_json::Value::String(f.to_string());
                    }
                }
            }
            for (_, child) in map.iter_mut() {
                coerce_error_code_json(child);
            }
        }
        serde_json::Value::Array(arr) => {
            for item in arr.iter_mut() {
                coerce_error_code_json(item);
            }
        }
        _ => {}
    }
}

/// 原地强转一整个 JSON body。返回一个新的 Bytes，其中 `error.code`（若存在
/// 且为数值）已被转为字符串；若 body 不是合法 JSON 或重新序列化失败，则原样
/// 返回原始字节。
fn coerce_json_body(body: &Bytes) -> Bytes {
    match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(mut v) => {
            coerce_error_code_json(&mut v);
            serde_json::to_vec(&v)
                .map(Bytes::from)
                .unwrap_or_else(|_| body.clone())
        }
        Err(_) => body.clone(),
    }
}

/// 强转 SSE chunk 里的 `error.code`。SSE 事件是按行划分的
///（`data: <json>\n\n`）；我们处理每个 `data:` 行：解析其 JSON payload、强转、
/// 再重新序列化。不是 `data:` 行、或 payload 不是合法 JSON 的行原样透传。
///
/// 本函数对单个 chunk 操作、不带跨 chunk 状态。跨 chunk 边界拆分的 `data:` 行
/// 会让那一段 payload 的 JSON 解析失败并被原样转发；实践上 NVIDIA 的错误事件
/// 很短、单一 chunk 到达。
fn coerce_sse_chunk(chunk: &Bytes) -> Bytes {
    // 快路径：绝大多数流式 chunk 是 token delta、没有 `code` 字段。当该 chunk
    // 确定不含 `"code"` 子串时，直接跳过逐行 JSON 解析。
    let text = match std::str::from_utf8(chunk) {
        Ok(s) => s,
        Err(_) => return chunk.clone(),
    };
    if !text.contains("\"code\"") {
        return chunk.clone();
    }
    let mut changed = false;
    let mut out = String::with_capacity(chunk.len());

    for line in text.split_inclusive('\n') {
        let trimmed = line.trim_end_matches('\n');
        let trimmed = trimmed.trim_end_matches('\r');
        if let Some(payload) = trimmed.strip_prefix("data:") {
            let json_str = payload.trim_start();
            if let Ok(mut v) = serde_json::from_str::<serde_json::Value>(json_str) {
                let before = serde_json::to_string(&v).unwrap_or_default();
                coerce_error_code_json(&mut v);
                let after = serde_json::to_string(&v).unwrap_or_default();
                if before != after {
                    out.push_str("data: ");
                    out.push_str(&after);
                    out.push_str(&line[trimmed.len()..]);
                    changed = true;
                    continue;
                }
            }
        }
        out.push_str(line);
    }

    if changed {
        Bytes::from(out)
    } else {
        chunk.clone()
    }
}

/// 构造一个带指定状态码与 OpenAI 风格 `{"error":{"message":..., "type":...}}`
/// body 的 JSON 错误响应。用于不支持的 API 形态（Responses / Anthropic
/// Messages），使客户端拿到一个明确的类型化信号、而非一个困惑的上游 404。
fn json_error(status: warp::http::StatusCode, message: &str) -> warp::reply::Response {
    let body =
        serde_json::json!({ "error": { "message": message, "type": "not_supported" } }).to_string();
    warp::http::Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Into::into(body))
        .unwrap_or_else(|_| {
            warp::http::Response::builder()
                .status(warp::http::StatusCode::INTERNAL_SERVER_ERROR)
                .body(Default::default())
                .unwrap()
        })
}

/// 用任意 `serde_json::Value`（例如上游 `/v1/models` 目录）构造一个 JSON
/// 响应，在原样透传 NVIDIA 真实模型列表时使用。
fn json_value_response(
    status: warp::http::StatusCode,
    v: &serde_json::Value,
) -> warp::reply::Response {
    let body = serde_json::to_vec(v).unwrap_or_default();
    warp::http::Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Into::into(body))
        .unwrap_or_else(|_| {
            warp::http::Response::builder()
                .status(warp::http::StatusCode::INTERNAL_SERVER_ERROR)
                .body(Default::default())
                .unwrap()
        })
}

/// 为日志构造一个紧凑、稳定的请求 body 摘要。捕获最可能与上游失败相关联的
/// 字段：model、message 数量、是否流式，以及 reasoning_effort / temperature /
/// max_tokens / top_p 的**真实值**（而非仅存在性）。摘要是 JSON 字符串，便于
/// `jq` 直接过滤。
///
/// 真值优先级：若字段是标量（数/串/布），原样记入；否则（对象/数组/JSON null）
/// 记一个 `"<present>"` 字符串占位，保留「该键存在」这一信号，便于 failure.log
/// 里区分「未设」与「设了但取不到标量」。
fn body_summary(parsed_body: &Option<serde_json::Value>) -> String {
    fn finalize(val: &serde_json::Value) -> serde_json::Value {
        match val {
            serde_json::Value::Number(_)
            | serde_json::Value::String(_)
            | serde_json::Value::Bool(_) => val.clone(),
            serde_json::Value::Null => serde_json::Value::String("<present:null>".to_string()),
            // 对象/数组取不到标量，但「该键存在」对诊断仍是有用信号。
            _ => serde_json::Value::String("<present>".to_string()),
        }
    }
    let mut summary = serde_json::Map::new();
    if let Some(v) = parsed_body {
        if let Some(m) = v.get("model").and_then(|x| x.as_str()) {
            summary.insert(
                "model".to_string(),
                serde_json::Value::String(m.to_string()),
            );
        }
        if let Some(messages) = v.get("messages").and_then(|x| x.as_array()) {
            summary.insert(
                "messages".to_string(),
                serde_json::Value::Number(serde_json::Number::from(messages.len())),
            );
        }
        if let Some(stream) = v.get("stream").and_then(|x| x.as_bool()) {
            summary.insert("stream".to_string(), serde_json::Value::Bool(stream));
        }
        for field in ["reasoning_effort", "temperature", "max_tokens", "top_p"] {
            if let Some(val) = v.get(field) {
                summary.insert(field.to_string(), finalize(val));
            }
        }
    }
    serde_json::Value::Object(summary).to_string()
}
fn apply_forwarded_response_headers(
    builder: &mut warp::http::response::Builder,
    resp_headers: Vec<(String, Vec<u8>)>,
    body_rewritten: bool,
) {
    for (key, value) in resp_headers {
        match key.as_str() {
            "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "content-length" => continue,
            "content-encoding" if body_rewritten => continue,
            _ => {}
        }
        if let Ok(hv) = warp::http::HeaderValue::from_bytes(&value) {
            if let Some(headers) = builder.headers_mut() {
                let key_bytes = key.as_bytes().to_vec();
                // 无法解析的 header 名直接跳过，不要塌缩成统一的 `x-unknown`——
                // 后者会把多个互不相同的上游 header 合并进同一个名字。
                if let Ok(hname) = warp::http::HeaderName::from_bytes(&key_bytes) {
                    headers.append(hname, hv);
                }
            }
        }
    }
}

impl Proxy {
    pub(crate) fn reconfigured(&self, next: &crate::Config) -> Self {
        let mut proxy = Self::with_resources(
            next,
            self.key_pool.clone(),
            self.metrics.clone(),
            self.client.clone(),
        );
        proxy.active = self.active.clone();
        proxy.limit = self.limit.clone();
        proxy.retired = self.retired.clone();
        proxy.network_breaker = self.network_breaker.clone();
        proxy
    }

    pub(crate) async fn retirement_remaining(&self, model: &str) -> u64 {
        self.retired
            .lock()
            .await
            .get(model)
            .map(|t| 300u64.saturating_sub(t.elapsed().as_secs()))
            .unwrap_or(0)
    }

    pub fn new(config: &crate::Config, key_pool: Arc<KeyPool>, metrics: Arc<Metrics>) -> Self {
        let client = reqwest::Client::builder()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .tcp_keepalive(Duration::from_secs(30))
            .pool_idle_timeout(Duration::from_secs(config.upstream_pool_idle_timeout_secs))
            .connect_timeout(Duration::from_secs(config.timeout.connect_seconds))
            .build()
            .expect("构建 reqwest 客户端失败");
        Self::with_resources(config, key_pool, metrics, client)
    }

    fn with_resources(
        config: &crate::Config,
        key_pool: Arc<KeyPool>,
        metrics: Arc<Metrics>,
        client: reqwest::Client,
    ) -> Self {
        Self {
            base_url: config.base_url.trim_end_matches('/').to_string(),
            key_pool,
            metrics,
            client,
            retired: Default::default(),
            models_cache: Default::default(),
            retry_config: config.retry.clone(),
            token_wait_ms: config.rate_limiter.token_wait_ms,
            network_breaker: Arc::new(NetworkBreaker::new(
                config.network_breaker_threshold,
                config.network_breaker_window_secs,
            )),
            per_key_network_breakers: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
            inject_stream_usage: config.inject_stream_usage,

            timeout: config.timeout.clone(),
            active: Default::default(),
            limit: (config.max_concurrency > 0)
                .then(|| Arc::new(tokio::sync::Semaphore::new(config.max_concurrency as usize))),
            retry_jitter_ms: config.retry_jitter_ms,
        }
    }
    fn metrics_model<'a>(&'a self, model: &'a str) -> &'a str {
        if !model.is_empty()
            && model.len() <= METRICS_MODEL_MAX_LEN
            && model
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_/.".contains(&b))
            && !model.starts_with("nvapi-")
            && self.metrics.admit_model_label(model)
        {
            model
        } else {
            METRICS_UNKNOWN_MODEL
        }
    }
    async fn handle_models(&self) -> warp::reply::Response {
        /// 上游目录缓存有效期。NVIDIA 偶尔上架新模型；永久缓存会让它们要等
        /// 进程重启才可见。
        const MODELS_CACHE_TTL: Duration = Duration::from_secs(300);
        // 持锁跨 fetch：并发首个请求串行，只有第一个真正打上游（其余在锁上
        // 等待后直接吃缓存）。无锁检查 + 取锁重检会让 N 个并发客户端在启动
        // 时同时击穿上游。
        let mut cache = self.models_cache.lock().await;
        if let Some((cached, at)) = &*cache {
            if at.elapsed() < MODELS_CACHE_TTL {
                return json_value_response(warp::http::StatusCode::OK, cached);
            }
        }

        let result = self
            .client
            .get(format!("{}/v1/models", self.base_url))
            .timeout(Duration::from_secs(10))
            .send()
            .await;

        if let Ok(resp) = result {
            if resp.status().is_success() {
                if let Ok(v) = resp.json::<serde_json::Value>().await {
                    if v.get("data").is_some() {
                        *cache = Some((v.clone(), std::time::Instant::now()));
                        return json_value_response(warp::http::StatusCode::OK, &v);
                    }
                }
            }
        }
        drop(cache);

        json_error(StatusCode::BAD_GATEWAY, "Model catalog unavailable")
    }

    /// 为给定的客户端 path/method/body 构造一个上游 reqwest 请求，并用 `key_str`
    /// 鉴权。逐跳与客户端提供的 auth header 被剥离。返回的 builder 已准备好
    /// `.send()`。
    ///
    /// `is_streaming` 控制一个显式 `Accept` 覆盖：NVIDIA（与多数 OpenAI 兼容服
    /// 务器）据 `Accept` 头而非仅 body 的 `stream` 字段来选择 SSE vs 缓冲 JSON。
    /// 一些客户端发 `stream:true` 但不带 `Accept: text/event-stream`，导致 NVIDIA
    /// 对一个客户端随后按 SSE 解析的请求返回缓冲 JSON——并使代理缓冲一个长 body，
    /// 触发 worker 背压（503 ResourceExhausted）。把 Accept 头与 `stream` 字段
    /// 同步强制使两端在传输形态上保持一致。
    #[allow(clippy::too_many_arguments)]
    fn build_upstream_request(
        &self,
        url: &str,
        method: &warp::http::Method,
        headers: &warp::http::HeaderMap,
        body: &bytes::Bytes,
        key_str: &str,
        is_streaming: bool,
        body_is_json: bool,
    ) -> reqwest::RequestBuilder {
        let mut req_builder = self.client.request(method.clone(), url);
        req_builder = req_builder
            .header(req_header::AUTHORIZATION, format!("Bearer {}", key_str))
            .header(req_header::USER_AGENT, "nvidia-key-proxy/0.1");
        // 当 body 被改写为规范 JSON 时，强制 Content-Type 为 application/json 以
        // 匹配我们实际上游发送的内容。客户端可能合法地以非 JSON Content-Type
        // 发一个 JSON payload（cc-switch 时好用 text/plain）；否则我们会把改写后
        // 的 JSON 字节标成 form-urlencoded/text 转发，NVIDIA 网关会拒/误解析——即使
        // body 内容合法也是协议错配。当 body 原样转发（解析失败）时，我们保留客户端
        // 的原始 Content-Type，使非 JSON 透传保持字节/标签忠实。
        // 把 Accept 与 stream 同步强制。这是"客户端是否要 SSE"的唯一真值源，
        // 且与 cc-switch /  Nvswitch / OpenAI SDK 直连 NVIDIA 时所做一致。
        //
        // H1（header 白名单）：此前这里是黑名单——逐跳/鉴权 header 被剥，但
        // 其它**任意**客户端 header 原样转发上游。NVIDIA 网关（及许多
        // OpenAI 兼容端）也认 `X-Api-Key` / `api-key` / `X-Goog-Api-Key` /
        // `OpenAI-Organization` / `Cookie` 等：一个不可信客户端能注入这些，用
        // 自己的上游凭证/组织覆盖代理注入的 `Bearer`，把代理变成打别人配额的
        // 开放 relay，或改变上游计费路由。改成**显式白名单**：只转发 W3C trace
        // 传播头与 request-id 系列；其余一概剥。`content-type` 在 body 未重序列
        // 化为 JSON 时按原值保留（非 JSON 透传的忠实性），由下方的强制设置覆盖
        // JSON 情形。`authorization`/`accept`/`user-agent` 由代理自己设，不转发。
        let strip_content_type = body_is_json;
        for (hkey, hvalue) in headers.iter() {
            let key_name = hkey.as_str();
            let allow = matches!(
                key_name,
                "x-request-id" | "request-id" | "traceparent" | "tracestate"
            ) || (key_name == "content-type" && !strip_content_type);
            if !allow {
                continue;
            }
            if let Ok(req_val) = ReqHeaderValue::from_bytes(hvalue.as_bytes()) {
                req_builder = req_builder.header(key_name, req_val);
            }
        }
        // 把 Accept 与 `stream` 同步强制。这是"客户端是否要 SSE"的唯一真值源，
        // 且与 cc-switch / OpenAI SDK 直连 NVIDIA 时所做一致。
        let accept_val = if is_streaming {
            "text/event-stream"
        } else {
            "application/json"
        };
        req_builder = req_builder.header(req_header::ACCEPT, accept_val);
        // body 被重序列化为 JSON 时强制 Content-Type。
        if body_is_json {
            req_builder = req_builder.header("content-type", "application/json");
        }
        if !body.is_empty() {
            req_builder = req_builder.body(body.clone());
        }
        req_builder
    }

    /// warp filter 调用的主入口。
    pub async fn handle_request(
        &self,
        path: String,
        method: warp::http::Method,
        headers: warp::http::HeaderMap,
        body: bytes::Bytes,
        _remote: Option<std::net::SocketAddr>,
    ) -> Result<warp::reply::Response, Rejection> {
        self.handle_request_with_query(path, method, headers, body, String::new())
            .await
    }

    pub(crate) async fn handle_request_with_query(
        &self,
        path: String,
        method: warp::http::Method,
        headers: warp::http::HeaderMap,
        body: Bytes,
        query: String,
    ) -> Result<warp::reply::Response, Rejection> {
        let start = std::time::Instant::now();
        self.metrics.inc_request();
        let result = self
            .forward(path, method, headers, body, &query, start)
            .await;
        if result.as_ref().is_ok_and(|r| r.status().is_success()) {
            self.metrics.inc_success();
        } else {
            self.metrics.inc_error();
        }
        self.metrics.observe_latency(start.elapsed());
        result
    }

    async fn forward(
        &self,
        path: String,
        method: warp::http::Method,
        headers: warp::http::HeaderMap,
        body: Bytes,
        query: &str,
        start: std::time::Instant,
    ) -> Result<warp::reply::Response, Rejection> {
        // ── 显式拒绝不支持的 API 形态 ────────────────────────────────────
        //
        // NVIDIA 仅服务 OpenAI Chat Completions。它不暴露 OpenAI Responses API
        //（`/v1/responses`）也不暴露 Anthropic Messages API（`/v1/messages`）——两者
        // 上游都会 404。与其静默转发这些端点无法解析的 body（只会得到一个困惑的上游
        // 4xx、毫无对客户端的提示），不如在获取 key 之前就明确拒绝。（对其中任一端点
        // 发一个无效 key 也会在网关 404，因此我们无法据"端点缺失"与"鉴权失败"区分——
        // 只按 path 严格拒绝。）
        // 从 Authorization header 提取 key（ Bearer <key> 格式），用于 per-key 网络熔断器查找。
        let key_str = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(|v| v.to_string())
            .unwrap_or_default();

        // ── 显式拒绝不支持的 API 形态 ────────────────────────────────────
        //
        // NVIDIA 仅服务 OpenAI Chat Completions。它不暴露 OpenAI Responses API
        //（`/v1/responses`）也不暴露 Anthropic Messages API（`/v1/messages`）——两者
        // 上游都会 404。与其静默转发这些端点无法解析的 body（只会得到一个困惑的上游
        // 4xx、毫无对客户端的提示），不如在获取 key 之前就明确拒绝。（对其中任一端点
        // 发一个无效 key 也会在网关 404，因此我们无法据"端点缺失"与"鉴权失败"区分——
        // 只按 path 严格拒绝。）
        if path.starts_with("/v1/responses") {
            return Ok(json_error(
                warp::http::StatusCode::NOT_IMPLEMENTED,
                "NVIDIA does not expose OpenAI's Responses API (/v1/responses). \
                 Send OpenAI Chat Completions requests to /v1/chat/completions.",
            ));
        }
        if path.starts_with("/v1/messages") {
            return Ok(json_error(
                warp::http::StatusCode::NOT_IMPLEMENTED,
                "NVIDIA only serves OpenAI Chat Completions format. \
                 The Anthropic Messages API (/v1/messages) is not supported.",
            ));
        }
        if method == warp::http::Method::GET
            && (path == "/v1/models"
                || path == "/v1/models/"
                || path.starts_with("/v1/models?")
                || path.starts_with("/v1/models/?"))
        {
            return Ok(self.handle_models().await);
        }
        if let Some(pkb) = self.per_key_network_breakers.read().await.get(&key_str) {
            if pkb.is_open() {
                let retry_after = pkb.retry_after_secs();
                warn!(
                    retry_after,
                    errors = pkb.errors.load(Ordering::Relaxed),
                    "Key {} per-key network circuit breaker open；直接拒绝（不发起上游调用）",
                    key_str
                );
                let body = serde_json::json!({
                    "error": {
                        "message": "Upstream network unavailable (per-key network circuit breaker open); retry later.",
                        "type": "per_key_network_breaker_open",
                    }
                })
                .to_string();
                let resp = warp::http::Response::builder()
                    .status(warp::http::StatusCode::SERVICE_UNAVAILABLE)
                    .header("content-type", "application/json")
                    .header("Retry-After", retry_after.to_string())
                    .body(Into::into(body))
                    .unwrap();
                return Ok(resp);
            }
        }

        // 为本客户端请求生成一个唯一关联 id。所有上游尝试（含重试）将共享此 id，
        // 使我们能在 failure.log 与 tracing 中追到重试链。掺入 unix 秒数（与
        // `failure_log::gen_req_id` 同风格）：纯进程计数器在进程重启后复位，r90
        // 之类短 id 会跨天碰撞（failure.log 实证：r90 在 09-08 与 09-23 各出现
        // 3 次），跨重启追重试链会串到不同请求上。
        let client_req_id = format!(
            "r{:x}_{}",
            time::OffsetDateTime::now_utc().unix_timestamp(),
            next_req_id()
        );

        let mut body_value: Option<serde_json::Value> = serde_json::from_slice(&body).ok();
        if path == "/v1/chat/completions" {
            compatibility::normalize(&mut body_value, self.inject_stream_usage, &client_req_id);
        }
        let body_summary = body_summary(&body_value);
        let body_bytes = body_value
            .as_ref()
            .map(|v| Bytes::from(serde_json::to_vec(v).unwrap()))
            .unwrap_or(body);
        let model = body_value
            .as_ref()
            .and_then(|v| v["model"].as_str())
            .unwrap_or_default();
        let is_streaming = body_value
            .as_ref()
            .and_then(|v| v.get("stream").and_then(|s| s.as_bool()))
            .unwrap_or(false);
        let mut url = self.base_url.clone();
        url.push_str(&path);

        debug!(client_req_id = %client_req_id, body_summary = %body_summary, "代理请求至: {} {}", method.as_str(), url);

        self.dispatch(dispatch::Request {
            method: &method,
            url: &url,
            query,
            headers: &headers,
            body: body_bytes,
            streaming: is_streaming,
            model,
            summary: body_summary,
            id: &client_req_id,
            is_json: body_value.is_some(),
            start,
        })
        .await
    }

    async fn backoff_sleep(&self, attempt: u32) {
        let base = self.retry_config.backoff_base_ms;
        let max = self.retry_config.backoff_max_ms;
        let jitter = self.retry_jitter_ms;
        // 首次重试 attempt 从 1 开始 → 延迟 = base
        let exp = if attempt == 0 { 0 } else { attempt - 1 };
        let mut delay = base.saturating_mul(1u64 << exp.min(20));
        delay = delay.min(max);
        // 加抖动：[0, jitter_ms] 区间的随机值
        if jitter > 0 {
            use rand::Rng;
            let mut rng = rand::thread_rng();
            delay = delay.saturating_add(rng.gen_range(0..=jitter));
        }
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }

    pub(crate) fn errors(&self) -> serde_json::Value {
        self.active.errors()
    }
    pub(crate) fn ongoing(&self) -> serde_json::Value {
        self.active.snapshot()
    }
}
#[cfg(test)]
mod tests;
