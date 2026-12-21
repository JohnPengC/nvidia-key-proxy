use super::*;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use wiremock::{matchers, Mock, MockServer, ResponseTemplate};

use crate::config::{Config, RetryConfig};
use crate::key_pool::KeyPool;
use crate::metrics::Metrics;
use crate::proxy::{InFlightGuard, NetworkBreaker};
use std::sync::atomic::Ordering;

// 进程级 guard：置一次，使本模块无任何集成测试写入用于生产诊断的磁盘
// failure.log。
static DISABLE_FAILURE_LOG: std::sync::Once = std::sync::Once::new();

/// 回归：`InFlightGuard` 被 drop 而未显式 `release()` 时必须正好 `dec_in_flight`
/// 一次——这是 cancel-drop 路径（client 断连时 warp 在 `await` 中途 drop 掉
/// handler future，于是没任何 `match result` 分支会跑显式 `release()`）。
/// 加 guard 之前，每条取消的请求漏 +1，永久压低该 key 的 acquire 分
///（`in_flight * IN_FLIGHT_PENALTY`）。这里 acquire（inc）、包进 guard、
/// *不 release 直接 drop*，断言计数器回到 0。
#[tokio::test]
async fn in_flight_guard_drops_dec_on_unreleased_drop() {
    let cfg = test_config("https://example.test", 3, 60);
    let pool = Arc::new(KeyPool::new(&cfg));
    // acquire 把 `in_flight` 提到 1（acquire_excluding 行里的 `inc_in_flight`）。
    let handle = pool.acquire().await.expect("active key must be available");
    let h_probe = handle.clone();
    assert_eq!(h_probe.in_flight(), 1, "acquire must bump in_flight to 1");
    // 把 acquire 到的 handle 包进 guard。不调 release() 直接 drop——
    // 模拟 client 取消时把 future 在 await 中途 drop。
    drop(InFlightGuard::new(handle));
    assert_eq!(
        h_probe.in_flight(),
        0,
        "InFlightGuard Drop must dec in_flight to 0 (cancel-drop path); \
             found {} — would mean +1 leaked per cancelled request",
        h_probe.in_flight()
    );
}

#[tokio::test]
async fn lease_is_released_only_after_last_owner() {
    let cfg = test_config("https://example.test", 3, 60);
    let pool = KeyPool::new(&cfg);
    let handle = pool.acquire().await.unwrap();
    let guard = Arc::new(InFlightGuard::new(handle.clone()));
    let lease = guard.clone();
    drop(guard);
    assert_eq!(handle.in_flight(), 1);
    drop(lease);
    assert_eq!(handle.in_flight(), 0);
}

#[tokio::test]
async fn replacing_lease_releases_previous_load() {
    let cfg = test_config("https://example.test", 3, 60);
    let pool = KeyPool::new(&cfg);
    let handle = pool.acquire().await.unwrap();
    let mut guard = InFlightGuard::new(handle.clone());
    let next = pool.acquire().await.unwrap();
    assert_eq!(handle.in_flight(), 2);
    drop(std::mem::replace(&mut guard, InFlightGuard::new(next)));
    assert_eq!(handle.in_flight(), 1);
    drop(guard);
    assert_eq!(handle.in_flight(), 0);
}

fn test_config(base_url: &str, max_retries: u32, request_timeout: u64) -> Config {
    DISABLE_FAILURE_LOG.call_once(|| {
        // SAFETY：本模块的测试在单进程内运行；该环境变量是进程级
        // 全局的，仅用于守护 failure-log 写入。
        unsafe {
            std::env::set_var("FAILURE_LOG_DISABLE", "1");
        }
    });
    let mut cfg = crate::config::test_defaults();
    cfg.listen_addr = "127.0.0.1:0".into();
    cfg.base_url = base_url.into();
    cfg.keys = vec!["fake-key".into()];
    cfg.rate_limiter.qps_per_key = 1000.0;
    cfg.rate_limiter.burst = 1000;
    cfg.rate_limiter.token_wait_ms = 0;
    cfg.cooldown.base_seconds = 1;
    cfg.cooldown.max_seconds = 2;
    cfg.timeout.request_seconds = request_timeout;
    cfg.retry = RetryConfig {
        max_retries,
        retry_transient: false,
        backoff_base_ms: 100,
        backoff_max_ms: 2000,
        auth_fail_threshold: 3,
        max_key_switches: 3,
    };
    cfg
}

async fn start_proxy(config: Config) -> SocketAddr {
    start_proxy_with_pool(config).await.0
}

async fn start_proxy_with_pool(config: Config) -> (SocketAddr, Arc<KeyPool>) {
    let state = crate::AppState::new(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        warp::serve(crate::build_routes(&state))
            .incoming(listener)
            .run(),
    );
    (addr, state.key_pool)
}

/// 回归（failure.log 2026-09-23 爆发）：网络错误（connect timeout / EOF）
/// 必须只降权、**不冷却** key。此前 `AttemptError::Network` 分支对每次网络
/// 错误 `mark_bad`——冷却 60s + fail_count++，客户端的并发请求在几秒内把
/// 全池打进 Cooling；网络错误与 key 无关（日志里 25 个 key 全部出现过同样
/// 的 connect timeout，且同一时段其他请求成功），冷却 key 治不了网络，
/// 网络恢复后还要等 cool_down_task 逐个捞回。这里用一个指向不可路由端口的
/// base_url 制造网络错误，断言失败后两个 key 仍处 Active。
#[tokio::test]
async fn network_error_does_not_cooldown_keys() {
    // 127.0.0.1:1 是保留的不可路由端口——连接会被立即拒绝（类似 EOF），
    // 触发 AttemptError::Network。allow_local_base_url 绕过 localhost 校验。
    let mut cfg = test_config("http://127.0.0.1:1", 1, 5);
    cfg.allow_local_base_url = true;
    cfg.keys = vec!["key-a".to_string(), "key-b".to_string()];
    let (addr, pool) = start_proxy_with_pool(cfg).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .body(r#"{"model":"m","messages":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 502, "网络错误应以外抛 BadGateway 收场");

    // 核心断言：网络错误后两个 key 都不得进入 Cooling——只有降权。
    let bad = pool.get_bad_keys().await;
    assert!(
        bad.is_empty(),
        "网络错误不得冷却 key（Cooling: {bad:?}）——冷却治不了跨 key 的网络故障，\
             只会把全池打进 Cooling 让后续请求 503"
    );
    let disabled = pool.get_disabled_keys().await;
    assert!(
        disabled.is_empty(),
        "网络错误不得禁用 key（Disabled: {disabled:?}）"
    );
    // sanity：key 仍可被 acquire（池子仍然活着）。
    assert!(
        pool.acquire().await.is_some(),
        "网络错误后池子必须仍能 acquire（状态保持 Active）"
    );
}

/// 全局网络熔断单元测试：连续 `threshold` 次网络错误后 `is_open()` 为真、
/// `retry_after_secs()` 反映剩余窗口；成功重置。
#[tokio::test]
async fn network_breaker_opens_after_threshold_and_resets_on_success() {
    let breaker = NetworkBreaker::new(3, 30);
    assert!(!breaker.is_open(), "初始关闭");
    breaker.record_error();
    breaker.record_error();
    assert!(!breaker.is_open(), "2 次 < 阈值 3，仍关闭");
    breaker.record_error();
    assert!(breaker.is_open(), "3 次达阈值，打开");
    let ra = breaker.retry_after_secs();
    assert!(
        (1..=30).contains(&ra),
        "Retry-After 应在 [1, 30] 内（剩余窗口），实际 {ra}"
    );
    // 成功 → 立即重置。
    breaker.record_success();
    assert!(!breaker.is_open(), "成功后应立即关闭");
    assert_eq!(breaker.retry_after_secs(), 0, "关闭时 Retry-After 为 0");
}

/// 全局网络熔断：窗口到期自动过期（无探测）。
#[tokio::test]
async fn network_breaker_window_expiry_reopens() {
    let breaker = NetworkBreaker::new(2, 30);
    breaker.record_error();
    breaker.record_error();
    assert!(breaker.is_open());
    // 手动把截止时间拨到过去——模拟窗口到期。
    breaker.open_until.store(
        time::OffsetDateTime::now_utc().unix_timestamp() - 1,
        Ordering::Relaxed,
    );
    assert!(
        !breaker.is_open(),
        "窗口到期后熔断应自动过期，让下一次请求重新尝试上游"
    );
}

/// 全局网络熔断：threshold = 0 完全禁用（任何错误都不打开）。
#[tokio::test]
async fn network_breaker_threshold_zero_disables() {
    let breaker = NetworkBreaker::new(0, 30);
    for _ in 0..100 {
        breaker.record_error();
    }
    assert!(!breaker.is_open(), "threshold=0 必须完全禁用熔断");
}

/// 集成回归（failure.log 2026-09-23 爆发）：全局网络熔断打开后，后续请求
/// 必须被快速 503 + `Retry-After`（不发起上游调用）；成功请求重置熔断。
#[tokio::test]
async fn network_breaker_fast_rejects_503_with_retry_after() {
    // base_url 指向不可路由端口——每个请求都网络错误。threshold=3、窗口
    // 60s：每个客户端请求自身重试 1 次、产生 2 条网络错误，故两个请求后
    // 计数达 4 ≥ 3，第三个请求应被快速 503。
    let mut cfg = test_config("http://127.0.0.1:1", 1, 5);
    cfg.allow_local_base_url = true;
    cfg.retry.retry_transient = true;
    cfg.network_breaker_threshold = 3;
    cfg.network_breaker_window_secs = 60;
    // 退避调小，让前两个请求快点失败。
    cfg.retry.backoff_base_ms = 10;
    cfg.retry_jitter_ms = 0;
    let (addr, _pool) = start_proxy_with_pool(cfg).await;
    let client = reqwest::Client::new();
    let url = format!("http://{}/v1/chat/completions", addr);

    // 前两个请求：网络错误 → 502（各产生 2 条错误，共 4 ≥ 阈值 3）。
    for i in 0..2 {
        let resp = client
            .post(&url)
            .body(r#"{"model":"m","messages":[]}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 502, "请求 {i}：网络错误应收 502");
    }

    // 第三个请求：熔断已打开 → 快速 503 + Retry-After。
    let start = std::time::Instant::now();
    let resp = client
        .post(&url)
        .body(r#"{"model":"m","messages":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 503, "熔断打开后应快速 503（不发起上游调用）");
    assert!(
        start.elapsed() < std::time::Duration::from_millis(500),
        "熔断拒绝必须快（无 connect 超时），实际 {:?}",
        start.elapsed()
    );
    let ra = resp
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    assert_eq!(
        ra,
        Some(60),
        "Retry-After 应反映熔断窗口（60s），实际 {ra:?}"
    );
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["type"], "network_breaker_open");
}

#[tokio::test]
async fn max_retries_zero_passes_401_through() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 5)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .body(r#"{"model":"m","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 401);
}

// ── 不支持的 API 形态拒绝（mod ①+②）────────────────────────────────

#[tokio::test]
async fn responses_endpoint_rejected_with_501() {
    let mock_server = MockServer::start().await;
    let addr = start_proxy(test_config(&mock_server.uri(), 0, 5)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/responses", addr))
        .body(r#"{"model":"m","input":"hi"}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 501);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["type"], "not_supported");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("/v1/chat/completions"));
}

#[tokio::test]
async fn messages_endpoint_rejected_with_501() {
    let mock_server = MockServer::start().await;
    let addr = start_proxy(test_config(&mock_server.uri(), 0, 5)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/messages", addr))
        .body(r#"{"model":"m","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 501);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["type"], "not_supported");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("/v1/messages"));
}

// ── /v1/models 透传 + 缓存（mod ③）─────────────────────────────────

#[tokio::test]
async fn models_passthrough_returns_upstream_catalog_and_caches() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .and(matchers::path("/v1/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "object": "list",
            "data": [
                {"id": "custom/model-a", "object": "model", "owned_by": "custom"}
            ]
        })))
        // 仅一次上游调用：第 2 个客户端请求必须命中缓存。
        .expect(1)
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 5)).await;
    let client = reqwest::Client::new();

    let resp1 = client
        .get(format!("http://{}/v1/models", addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp1.status(), 200);
    let body1: serde_json::Value = resp1.json().await.unwrap();
    assert_eq!(body1["data"][0]["id"], "custom/model-a");

    let resp2 = client
        .get(format!("http://{}/v1/models", addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), 200);
    let body2: serde_json::Value = resp2.json().await.unwrap();
    assert_eq!(body2["data"][0]["id"], "custom/model-a");
}

// ── stream_options.include_usage 注入（mod ④）──────────────────────

#[tokio::test]
async fn stream_options_injected_for_streaming() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 5)).await;
    let client = reqwest::Client::new();
    let _resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .json(&serde_json::json!({"model": "m", "messages": [], "stream": true}))
        .send()
        .await
        .unwrap();

    let requests = mock_server.received_requests().await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["stream"], true);
    assert_eq!(body["stream_options"]["include_usage"], true);
}

#[tokio::test]
async fn stream_options_not_overridden_when_client_disables() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 5)).await;
    let client = reqwest::Client::new();
    let _resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .json(&serde_json::json!({
            "model": "m",
            "messages": [],
            "stream": true,
            "stream_options": {"include_usage": false}
        }))
        .send()
        .await
        .unwrap();

    let requests = mock_server.received_requests().await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["stream_options"]["include_usage"], false);
}

#[tokio::test]
async fn max_retries_one_retries_once() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(401))
        .expect(2)
        .mount(&mock_server)
        .await;

    let mut cfg = test_config(&mock_server.uri(), 1, 5);
    cfg.keys.push("second-key".into());
    let addr = start_proxy(cfg).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .body(r#"{"model":"m","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 401);
}

#[tokio::test]
async fn opt_in_internal_500_retries_then_succeeds() {
    let mock_server = MockServer::start().await;
    let shell_seen = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let shell_seen_c = shell_seen.clone();
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(move |_req: &wiremock::Request| {
            let n = shell_seen_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                // 第一次尝试：瞬时 500。
                ResponseTemplate::new(500).set_body_json(serde_json::json!({
                    "message": "Failed to generate completions",
                    "type": "Internal Server Error",
                    "code": 500,
                }))
            } else {
                // 重试：正常的非空 completion。
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "id": "cc-500",
                    "object": "chat.completion",
                    "model": "z-ai/glm-5.2",
                    "created": 1,
                    "choices": [{
                        "index": 0,
                        "message": {"role": "assistant", "content": "ok"},
                        "finish_reason": "stop",
                    }],
                    "usage": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3},
                }))
            }
        })
        .expect(2)
        .mount(&mock_server)
        .await;

    let mut cfg = test_config(&mock_server.uri(), 3, 60);
    cfg.retry.retry_transient = true;
    let addr = start_proxy(cfg).await;
    let client = reqwest::Client::new();
    let resp = client
            .post(format!("http://{}/v1/chat/completions", addr))
            .header("content-type", "application/json")
            .body(r#"{"model":"z-ai/glm-5.2","messages":[{"role":"user","content":"hi"}],"stream":false}"#)
            .send()
            .await
            .unwrap();

    assert_eq!(
        resp.status(),
        200,
        "500 should have been retried to a successful completion"
    );
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["id"].as_str(), Some("cc-500"));
    assert_eq!(
        shell_seen.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "exactly two upstream calls (initial 500 + retry 200)"
    );
}

#[tokio::test]
async fn last_attempt_does_not_backoff() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(401))
        .expect(2)
        .mount(&mock_server)
        .await;

    let mut cfg = test_config(&mock_server.uri(), 1, 5);
    cfg.keys.push("second-key".into());
    cfg.retry.backoff_base_ms = 500;
    let addr = start_proxy(cfg).await;

    let client = reqwest::Client::new();
    let start = Instant::now();
    let _resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .body(r#"{"model":"m","messages":[]}"#)
        .send()
        .await
        .unwrap();
    let elapsed = start.elapsed();

    // 只有初次尝试 + 1 次重试，最后一次尝试前不退避。
    // 给一个宽裕的余量以避免 flaky。
    assert!(
        elapsed < Duration::from_millis(450),
        "expected no backoff before last attempt, elapsed {:?}",
        elapsed
    );
}

#[tokio::test]
async fn request_timeout_covers_response_delay() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(3)))
        .expect(1..)
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 1)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .body(r#"{"model":"m","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 504);
}

/// 上游返回 503 且 `error.code` 为数字（NVIDIA 真实形态），非流式。
/// 验证代理出口 body 里 `error.code` 被转成字符串。
#[tokio::test]
async fn numeric_error_code_coerced_non_streaming() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(503).set_body_json(serde_json::json!({
            "error": {
                "message": "ResourceExhausted: All workers are busy, please retry later",
                "type": "Service Unavailable",
                "code": 503
            }
        })))
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .header("content-type", "application/json")
        .body(r#"{"model":"m","stream":false,"messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.unwrap();
    let code = body
        .get("error")
        .and_then(|e| e.get("code"))
        .expect("error.code present");
    assert!(
        code.is_string(),
        "error.code should be a string after coercion, got: {:?}",
        code
    );
    assert_eq!(code.as_str(), Some("503"));
}

/// 上游返回 503 + 数字 code，但客户端请求 `stream:true`。
/// 上游错误不是 SSE 格式，代理走缓冲路径，coerce 必须生效。
#[tokio::test]
async fn numeric_error_code_coerced_streaming_non_sse_error() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(503)
                .insert_header("content-type", "application/json")
                .set_body_json(serde_json::json!({
                    "error": {
                        "message": "ResourceExhausted",
                        "type": "Service Unavailable",
                        "code": 503
                    }
                })),
        )
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .header("content-type", "application/json")
        .body(r#"{"model":"m","stream":true,"messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 503);
    let body: serde_json::Value = resp.json().await.unwrap();
    let code = body
        .get("error")
        .and_then(|e| e.get("code"))
        .expect("error.code present");
    assert!(
        code.is_string(),
        "streaming + non-SSE error: error.code should be string, got: {:?}",
        code
    );
    assert_eq!(code.as_str(), Some("503"));
}

/// 客户端请求 `stream:true`，上游返回 200 + SSE，但在流中途发 error event，
/// error event 的 data 里 `error.code` 是数字。
/// 这条路径走 `handle_passthrough_stream` → `coerce_sse_chunk`，
/// 数字 `code` 必须被逐行 coerce 成字符串。
#[test]
fn coerce_sse_chunk_turns_numeric_code_into_string() {
    let sse_error = "data: {\"error\":{\"message\":\"x\",\"code\":400}}\n\n";
    let coerced = super::coerce_sse_chunk(&bytes::Bytes::from_static(sse_error.as_bytes()));
    let coerced_str = std::str::from_utf8(&coerced).unwrap();
    assert!(
        coerced_str.contains("\"code\":\"400\""),
        "coerce_sse_chunk should coerce numeric code to string, got: {}",
        coerced_str
    );
    assert!(
        !coerced_str.contains("\"code\":400"),
        "no raw numeric code should remain, got: {}",
        coerced_str
    );
}

#[test]
fn sse_preserves_byte_boundaries_and_crlf_when_rewriting() {
    let input =
        "data: {\"text\":\"你好🌏\"}\r\n\r\ndata: {\"error\":{\"code\":400}}\r\n\r\ndata: [DONE]";
    let expected = input.replace(":400", ":\"400\"");
    for size in 1..=input.len() {
        let mut tap = super::CoerceSseTap {
            inner: (),
            lines: Default::default(),
        };
        let mut output = Vec::new();
        for chunk in input.as_bytes().chunks(size) {
            output.extend_from_slice(&tap.feed(&bytes::Bytes::copy_from_slice(chunk)));
        }
        output.extend_from_slice(&tap.flush_trailing().unwrap());
        assert_eq!(output, expected.as_bytes(), "chunk size {size}");
        assert!(tap.flush_trailing().is_none());
    }
}

#[test]
fn oversize_and_invalid_lines_pass_through_and_parser_recovers() {
    let mut tap = super::CoerceSseTap {
        inner: (),
        lines: Default::default(),
    };
    let prefix = bytes::Bytes::from(vec![b'a'; 2 * 1024 * 1024]);
    assert!(tap.feed(&prefix).is_empty());
    let overflow = tap.feed(&bytes::Bytes::from_static(b"x"));
    assert_eq!(&overflow[..prefix.len()], prefix.as_ref());
    assert_eq!(overflow.last(), Some(&b'x'));
    let rest = bytes::Bytes::from_static(b"data: {\"error\":{\"code\":400}}\n\xff\n");
    assert_eq!(tap.feed(&rest), rest);
    let next = bytes::Bytes::from_static(b"data: {\"error\":{\"code\":400}}\n");
    assert_eq!(tap.feed(&next), "data: {\"error\":{\"code\":\"400\"}}\n");
    tap.feed(&bytes::Bytes::from_static(b"\xe4\xbd"));
    assert_eq!(tap.flush_trailing().unwrap().as_ref(), b"\xe4\xbd");
}

#[tokio::test]
async fn coerce_sse_tap_reassembles_data_line_split_across_chunks() {
    // S4：一个数值 `error.code` 事件被拆到两个 chunk 边界上——前半截缺尾 `\n`，
    // 后半截补全事件尾。旧逐-chunk coerce_sse_chunk 会在每半失败 JSON 解析、
    // 原样透传 → 数值 code 漏过。CoerceSseTap 必须把整行重拼后再强转。
    let whole = "data: {\"error\":{\"message\":\"x\",\"code\":400}}\n\n".to_string();
    let half = whole.len() / 2;
    let (a, b) = whole.split_at(half);
    let chunks: Vec<Result<bytes::Bytes, std::io::Error>> = vec![
        Ok(bytes::Bytes::from(a.to_string())),
        Ok(bytes::Bytes::from(b.to_string())),
    ];
    let stream = futures_util::stream::iter(chunks);
    let mut tap = super::CoerceSseTap {
        inner: stream,
        lines: Default::default(),
    };
    let mut collected = Vec::new();
    use futures_util::StreamExt;
    while let Some(r) = tap.next().await {
        collected.extend_from_slice(&r.unwrap());
    }
    let out = String::from_utf8(collected).unwrap();
    assert!(
        out.contains("\"code\":\"400\""),
        "split-chunk numeric code must be coerced to string, got: {}",
        out
    );
    assert!(
        !out.contains("\"code\":400"),
        "no raw numeric code should remain after reassembly, got: {}",
        out
    );
}

#[tokio::test]
async fn coerce_sse_tap_preserves_bytes_when_no_coercion_applies() {
    // 非 `code` 的普通 delta chunk：CoerceSseTap 不得改动任何字节，且整段
    //（chunk 以 `\n\n` 结束）必须一次性 emit，无 hold-back。
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n".to_string();
    let chunks: Vec<Result<bytes::Bytes, std::io::Error>> =
        vec![Ok(bytes::Bytes::from(body.clone()))];
    let stream = futures_util::stream::iter(chunks);
    let mut tap = super::CoerceSseTap {
        inner: stream,
        lines: Default::default(),
    };
    let mut collected = Vec::new();
    use futures_util::StreamExt;
    while let Some(r) = tap.next().await {
        collected.extend_from_slice(&r.unwrap());
    }
    assert_eq!(
        String::from_utf8(collected).unwrap(),
        body,
        "non-coerced SSE body must pass through byte-identical"
    );
}

#[tokio::test]
async fn coerce_sse_tap_never_loses_trailing_fragment_on_stream_end() {
    // 一个无最终 `\n` 的尾残行（合法 SSE 不会这样，但防御）：流结束时
    // flush_trailing 必须把它放行，字节不丢。
    let body = "data: {\"error\":{\"message\":\"x\",\"code\":401}}".to_string(); // 无尾 \n\n
    let chunks: Vec<Result<bytes::Bytes, std::io::Error>> =
        vec![Ok(bytes::Bytes::from(body.clone()))];
    let stream = futures_util::stream::iter(chunks);
    let mut tap = super::CoerceSseTap {
        inner: stream,
        lines: Default::default(),
    };
    let mut collected = Vec::new();
    use futures_util::StreamExt;
    while let Some(r) = tap.next().await {
        collected.extend_from_slice(&r.unwrap());
    }
    let out = String::from_utf8(collected).unwrap();
    assert!(
        out.contains("\"code\":\"401\""),
        "trailing fragment must be flushed & coerced, got: {}",
        out
    );
}

#[tokio::test]
async fn numeric_error_code_in_sse_stream_is_coerced() {
    let sse_error = "data: {\"error\":{\"message\":\"x\",\"code\":400}}\n\n";
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_raw(sse_error, "text/event-stream"),
        )
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .header("content-type", "application/json")
        .body(r#"{"model":"m","stream":true,"messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("\"code\":\"400\""),
        "SSE error event should have numeric code coerced to string, got: {}",
        body
    );
    assert!(
        !body.contains("\"code\":400"),
        "no raw numeric code should remain in SSE output, got: {}",
        body
    );
}

#[tokio::test]
async fn rewritten_json_body_forces_application_json_content_type_upstream() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
            .and(matchers::path("/v1/chat/completions"))
            .and(matchers::header("content-type", "application/json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "x", "object": "chat.completion", "model": "m",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}]
            })))
            .expect(1)
            .mount(&mock_server)
            .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        // 故意使用非 JSON 的 Content-Type，但带一个合法 JSON body。
        .header("content-type", "text/plain")
        .body(r#"{"model":"m","messages":[{"role":"user","content":"hi"}]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(
            resp.status(),
            200,
            "rewritten JSON body should reach upstream as content-type=application/json (got {}, body={:?})",
            resp.status(),
            resp.text().await.unwrap_or_default()
        );
}

/// 非规范的 `reasoning_effort` 字符串（如 "max"）被静默 drop 后转发——
/// NVIDIA 会对它们返回 400，所以 drop 让请求成功，而不必让 client 改写
/// 其 body。
#[tokio::test]
async fn noncanonical_reasoning_effort_max_is_dropped() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "x", "object": "chat.completion", "model": "m", "choices": [{"message":{"content":"ok"}}]
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .header("content-type", "application/json")
        .body(r#"{"model":"m","messages":[],"reasoning_effort":"max"}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(
        resp.status(),
        200,
        "non-canonical reasoning_effort should be dropped, not 400"
    );
}

/// 布尔 `reasoning_effort: true` 被改写成 "high" 后转发，而不是被拒。
/// cc-switch / OpenAI o1 风格的 client 会发 `true`/`false`，期望代理
/// 接受它们。
#[tokio::test]
async fn reasoning_effort_true_is_rewritten_to_high() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "x", "object": "chat.completion", "model": "m", "choices": [{"message":{"content":"ok"}}]
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .header("content-type", "application/json")
        .body(r#"{"model":"m","messages":[],"reasoning_effort":true}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(
        resp.status(),
        200,
        "reasoning_effort=true should be rewritten to 'high' and forwarded"
    );
}

/// 合法的 `reasoning_effort` 值正常转发。
#[tokio::test]
async fn valid_reasoning_effort_is_forwarded() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "model": "m",
            "choices": [{"message":{"content":"ok"}}]
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .header("content-type", "application/json")
        .body(r#"{"model":"m","messages":[],"reasoning_effort":"high"}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
}

// ── tools 规范化（mod：ToolDescription.description null→empty）────

/// 扁平形状的 tool 带 `description: null` 时，转发前必须被 coerce 成 `""`，
/// 且请求仍要成功。NVIDIA 的 pydantic ToolDescription 对 null
/// description 返回 400；failure.log 显示这会级联成 cc-switch 的
/// "Empty choices array" 422。
#[tokio::test]
async fn tool_flat_null_description_normalized_to_empty() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
            .and(matchers::path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "x", "object": "chat.completion", "model": "m",
                "choices": [{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]
            })))
            .expect(1)
            .mount(&mock_server)
            .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
            .post(format!("http://{}/v1/chat/completions", addr))
            .header("content-type", "application/json")
            .body(r#"{"model":"m","messages":[],"tools":[{"type":"function","name":"t","description":null,"parameters":{}}]}"#)
            .send()
            .await
            .unwrap();

    assert_eq!(
        resp.status(),
        200,
        "flat tool with null description should be coerced, not 400"
    );

    let requests = mock_server.received_requests().await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    let desc = body["tools"][0]["description"]
        .as_str()
        .expect("flat description should be a string after coercion");
    assert_eq!(
        desc, "",
        "null description should become empty string, got {:?}",
        body["tools"][0]["description"]
    );
}

/// 嵌套的 OpenAI 规范形状 `{type:function, function:{...}}` 若缺失
/// `function.description`，必须回填 `""`。
#[tokio::test]
async fn tool_nested_missing_description_backfilled_to_empty() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
            .and(matchers::path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "x", "object": "chat.completion", "model": "m",
                "choices": [{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]
            })))
            .expect(1)
            .mount(&mock_server)
            .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
            .post(format!("http://{}/v1/chat/completions", addr))
            .header("content-type", "application/json")
            .body(r#"{"model":"m","messages":[],"tools":[{"type":"function","function":{"name":"t","parameters":{}}}],"stream":false}"#)
            .send()
            .await
            .unwrap();

    assert_eq!(
        resp.status(),
        200,
        "nested tool with missing description should be backfilled, not 400"
    );

    let requests = mock_server.received_requests().await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    let desc = body["tools"][0]["function"]["description"]
        .as_str()
        .expect("nested function.description should be a string after backfill");
    assert_eq!(desc, "", "missing description should become empty string");
    // 健全性检查：非 null 的 description 原样保留。
    let name = body["tools"][0]["function"]["name"].as_str().unwrap();
    assert_eq!(name, "t");
}

/// 带真实非空 `description` 的 tool 必须原样通过（normalizer 在字段
/// 已合法时是 no-op）。
#[tokio::test]
async fn tool_nonempty_description_preserved() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
            .and(matchers::path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "x", "object": "chat.completion", "model": "m",
                "choices": [{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]
            })))
            .expect(1)
            .mount(&mock_server)
            .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
            .post(format!("http://{}/v1/chat/completions", addr))
            .header("content-type", "application/json")
            .body(r#"{"model":"m","messages":[],"tools":[{"type":"function","function":{"name":"t","description":"real desc","parameters":{}}}],"stream":false}"#)
            .send()
            .await
            .unwrap();

    assert_eq!(resp.status(), 200);
    let requests = mock_server.received_requests().await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(
        body["tools"][0]["function"]["description"].as_str(),
        Some("real desc")
    );
}

#[tokio::test]
async fn non_stream_normal_response_passes_through_unchanged() {
    let mock_body = serde_json::json!({
        "id": "cc-7", "object": "chat.completion", "model": "m",
        "choices": [{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
    });
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(mock_body.clone()))
        .expect(1)
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 60)).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .header("content-type", "application/json")
        .body(r#"{"model":"m","messages":[],"stream":false}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    // 逐字节保真：choices/content 不变，无任何注入。
    assert_eq!(
        body["choices"][0]["message"]["content"].as_str(),
        Some("hi")
    );
    assert_eq!(body["id"].as_str(), Some("cc-7"));
    assert_eq!(body["usage"]["total_tokens"].as_u64(), Some(2));
}

#[tokio::test]
async fn h1_dangerous_client_headers_not_forwarded_to_upstream() {
    let mock_server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
        .mount(&mock_server)
        .await;

    let addr = start_proxy(test_config(&mock_server.uri(), 0, 5)).await;
    let client = reqwest::Client::new();
    let _resp = client
        .post(format!("http://{}/v1/chat/completions", addr))
        .header("content-type", "application/json")
        .header("x-api-key", "attacker-upstream-key")
        .header("api-key", "attacker-upstream-key-2")
        .header("x-goog-api-key", "attacker-gcp-key")
        .header("openai-organization", "attacker-org")
        .header("cookie", "session=attacker-session")
        .header("x-forwarded-for", "1.2.3.4")
        .header(
            "traceparent",
            "00-0af7651916cd43dd8448123456789abcdef-0123456789abcdef-01",
        )
        .body(r#"{"model":"m","messages":[]}"#)
        .send()
        .await
        .unwrap();

    let requests = mock_server.received_requests().await.unwrap();
    assert!(!requests.is_empty());
    let upstream_headers = &requests[0].headers;
    // wiremock 的 Request.headers 是 HashMap<HeaderName, HeaderValues>；按
    // HeaderName.as_str() 收一把小写键，避免在两个 `http` 版本的 HeaderName
    // 之间做不安全的跨类型转换。
    let keys: std::collections::HashSet<&str> =
        upstream_headers.keys().map(|k| k.as_str()).collect();
    for banned in [
        "x-api-key",
        "api-key",
        "x-goog-api-key",
        "openai-organization",
        "cookie",
        "x-forwarded-for",
    ] {
        assert!(
            !keys.contains(banned),
            "危险 header {banned} 不应被转发到上游，但上游收到了"
        );
    }
    // 代理注入的鉴权头必须由代理掌控，而非来自客户端。
    let auth = upstream_headers
        .iter()
        .find(|(k, _)| k.as_str() == "authorization")
        .map(|(_, v)| v.to_str().unwrap_or(""))
        .unwrap();
    assert_eq!(auth, "Bearer fake-key");
    // 白名单内的 W3C trace 头仍应转发。
    assert!(
        keys.contains("traceparent"),
        "traceparent 应被转发（白名单），但未出现在上游请求中"
    );
}

#[test]
fn parse_usage_pulls_components() {
    let v = serde_json::json!({
        "id": "x",
        "usage": { "prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15 }
    });
    let u = parse_usage(&v).expect("usage present");
    assert_eq!(u.prompt, Some(10));
    assert_eq!(u.completion, Some(5));
    assert_eq!(u.total, Some(15));
}

#[test]
fn parse_usage_absent_returns_none() {
    let v = serde_json::json!({"id": "x", "choices": []});
    assert!(parse_usage(&v).is_none());
}

#[test]
fn parse_usage_negative_clamped_to_zero() {
    let v = serde_json::json!({"usage": {"prompt_tokens": -3, "total_tokens": -3}});
    let u = parse_usage(&v).expect("usage present");
    assert_eq!(u.prompt, Some(0));
    assert_eq!(u.total, Some(0));
}

#[tokio::test]
async fn sse_outcome_survives_frame_boundaries_without_replay() {
    for (data, expected) in [
        (
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{}]}}]}\r\n\r\ndata: [DONE]",
            SseOutcome::Completed,
        ),
        (
            "data: {\"choices\":[{\"finish_reason\":\"stop\"}]}\n\n",
            SseOutcome::Unconfirmed,
        ),
        (
            "data: {\"error\":{\"code\":503}}\n\ndata: [DONE]\n\n",
            SseOutcome::UpstreamError,
        ),
        (
            "event: error\ndata: unavailable\n\n",
            SseOutcome::UpstreamError,
        ),
    ] {
        let mut tap = UsageTap {
            inner: futures_util::stream::iter(
                data.as_bytes()
                    .chunks(1)
                    .map(|b| Ok(Bytes::copy_from_slice(b))),
            ),
            metrics: Arc::new(Metrics::new()),
            lines: Default::default(),
            timing: None,
            sse: Some(SseOutcome::Interrupted),
            usage: None,
            saw_choices: false,
            saw_empty_choices: false,
            saw_any_json: false,
            status: Some(200),
            client_req_id: String::new(),
        };
        let mut forwarded = Vec::new();
        while let Some(bytes) = tap.next().await {
            forwarded.extend_from_slice(&bytes.unwrap());
        }
        assert_eq!(forwarded, data.as_bytes());
        assert_eq!(tap.sse, Some(expected));
    }
}

/// 直接驱动 `UsageTap::feed`，确认它抽出最后见到的 `usage`，包括 `data:`
/// 行被拆在两个 chunk 里的情况。
#[test]
fn usage_tap_feed_captures_usage_across_chunks() {
    let mut tap = UsageTap {
        inner: futures_util::stream::empty(),
        metrics: Arc::new(Metrics::new()),
        lines: Default::default(),
        sse: None,
        timing: None,
        usage: None,
        saw_choices: false,
        saw_empty_choices: false,
        saw_any_json: false,
        status: None,
        client_req_id: String::new(),
    };
    // 第一 chunk：一个 token delta（无 usage）+ 一行不完整的 data 行。
    tap.feed(&Bytes::from_static(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"usage\":{\"prompt_tokens\":7,",
        ));
    assert!(tap.usage.is_none(), "usage not yet complete");
    // 第二 chunk 补全那行被拆开的 data 行，再接一个最终 usage 事件。
    tap.feed(&Bytes::from_static(
        b"\"completion_tokens\":3,\"total_tokens\":10}}\n\n",
    ));
    let u = tap.usage.expect("usage captured");
    assert_eq!(u.prompt, Some(7));
    assert_eq!(u.completion, Some(3));
    assert_eq!(u.total, Some(10));
}

/// 回归：`bytes_stream()` 可能把一个多字节 UTF-8 码点拆进两个 chunk。
/// 在跨 chunk UTF-8 重组修复之前，`feed` 做 `from_utf8(chunk)`，遇到 `Err`
/// 就返回，把整个第一个 chunk 从 `carry` 丢弃——于是跨在边界上的 data 行
/// 永远到不了 `classify_json_line`，`usage` / `saw_choices` 被悄悄少计。
/// 这只是指标层的丢失（client 字节始终原样转发），但 tap 是本请求唯一的
/// usage 记录，对可观测性重要。我们把 `"café"` 的多字节 `é`
///（U+00E9、两个 UTF-8 字节 0xC3 0xA9）拆进两次 feed、合起来承载一条完整
/// 的带 usage 事件的 `data:` 行——tap 必须仍能解析并记录它。
#[test]
fn usage_tap_handles_multibyte_utf8_split_across_chunks() {
    let mut tap = UsageTap {
        inner: futures_util::stream::empty(),
        metrics: Arc::new(Metrics::new()),
        lines: Default::default(),
        sse: None,
        timing: None,
        usage: None,
        saw_choices: false,
        saw_empty_choices: false,
        saw_any_json: false,
        status: None,
        client_req_id: String::new(),
    };
    // 第一 chunk 在码点中段截断：café = 'c','a','f',0xC3,0xA9。
    // 我们在 0xC3 之后切，使下次 feed 的首字节（0xA9）补全 é。
    // 该 chunk 还带一行完整的首条 data: 行 + 一个未闭合的 JSON
    // 对象，其字符串值正好在被截断的 é 中段结束。
    let mut full1: Vec<u8> = b"data: {\"choices\":[{\"delta\":{\"content\":\"caf".to_vec();
    full1.push(0xC3);
    let mut chunk2: Vec<u8> = vec![0xA9];
    chunk2.extend_from_slice(b"\"}}]}\n\n");
    chunk2.extend_from_slice(
        b"data: {\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":1,\"total_tokens\":5}}\n\n",
    );
    tap.feed(&Bytes::from(full1.clone()));
    assert!(
        tap.usage.is_none(),
        "first chunk is a partial line + partial UTF-8"
    );
    tap.feed(&Bytes::from(chunk2.clone()));
    let u = tap
        .usage
        .expect("usage captured across multibyte UTF-8 split");
    assert_eq!(u.prompt, Some(4));
    assert_eq!(u.completion, Some(1));
    assert_eq!(u.total, Some(5));
    // 而那条跨越边界的非空 choices 行也必须被分类——否则
    // 空 choices 诊断会假命中。
    assert!(
        tap.saw_choices,
        "choices event spanning UTF-8 split must be parsed"
    );
}

// ── 空 choices 诊断：分类但不误判 ──

/// 辅助：把一个 body 喂过一个 `UsageTap`（内层用 `empty()` 流，所以
/// 真正被测的只有 `feed`/`flush_trailing`），再跑流结束逻辑，回报空
/// choices 警告*是否*会触发。镜像 `Stream` 里的 `Poll::Ready(None)` 分支。
fn empty_choices_would_warn(body: &[u8], status: Option<u16>) -> bool {
    let mut tap = UsageTap {
        inner: futures_util::stream::empty(),
        metrics: Arc::new(Metrics::new()),
        lines: Default::default(),
        sse: None,
        timing: None,
        usage: None,
        saw_choices: false,
        saw_empty_choices: false,
        saw_any_json: false,
        status,
        client_req_id: String::from("t"),
    };
    // 把整段 body 当作一块喂入；`feed` 处理完整行，
    // `flush_trailing` 排干 body 里没有结尾换行的剩余内容。
    tap.feed(&Bytes::copy_from_slice(body));
    tap.flush_trailing();
    // 与 poll_next 的 Ready(None) 分支同 guard。
    tap.saw_empty_choices && !tap.saw_choices
}

/// 真正病态的情形：一个 2xx、只用 usage 的 SSE 终末 chunk 带
/// `choices: []`（且有 usage）。这正是 cc-switch 聚合后 422 的那种——
/// 诊断必须触发。
#[test]
fn empty_choices_diagnostic_fires_on_empty_choices_json() {
    let body = b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":0,\"total_tokens\":1}}\n";
    assert!(
        empty_choices_would_warn(body, Some(200)),
        "an empty-choices JSON object on a 2xx stream must trigger the diagnostic",
    );
}

/// 非流式 ChatCompletions 响应是单行 JSON、无尾换行。即便缺 `'\n'`，
/// `flush_trailing` 也必须读到它非空的 `choices`，让诊断**不**误报。
#[test]
fn empty_choices_diagnostic_quiet_on_nonstream_json_without_newline() {
    let body = b"{\"id\":\"x\",\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}";
    assert!(
        !empty_choices_would_warn(body, Some(200)),
        "a normal non-streaming response (single JSON line, non-empty choices) must not warn",
    );
}

/// 一个流式响应：先有内容 delta，后跟一个只用 usage 的终末 chunk
///（`choices:[]`）。更早的非空 `choices` 让诊断保持安静——这是常见的
/// OpenAI 流式收尾形态。
#[test]
fn empty_choices_diagnostic_quiet_when_real_choice_preceded_usage_tail() {
    let body = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n";
    assert!(
        !empty_choices_would_warn(body, Some(200)),
        "a real choice earlier in the stream suppresses the empty-tail warning",
    );
}

/// 非 JSON 的成功 body（text/plain 上游，或任何我们无法按 JSON 解析的
/// body）绝不能触发诊断——没有可空的 choices 数组可言，于是 cc-switch 那条
/// 触发器不适用。
#[test]
fn empty_choices_diagnostic_quiet_on_text_body() {
    let body = b"hello world this is not json at all\n";
    assert!(
        !empty_choices_would_warn(body, Some(200)),
        "text/non-JSON bodies must not false-positive the empty-choices diagnostic",
    );
}

/// 错误形态的 body（`{"error":...}`）刻意按 JSON 解析、根本没有 `choices`
/// 键——这不会置 `saw_empty_choices`，于是诊断保持安静。
///（cc-switch 的 "No choices in response" 是另一条上游处理路径。）
#[test]
fn empty_choices_diagnostic_quiet_on_error_body_no_choices_key() {
    let body = b"{\"error\":{\"message\":\"bad\",\"type\":\"BadRequestError\",\"code\":400}}\n";
    assert!(
        !empty_choices_would_warn(body, Some(200)),
        "an error body with no choices key is not the empty-choices case",
    );
}
#[test]
fn body_summary_records_real_scalar_values_not_presence_flags() {
    // U3：max_tokens / temperature / top_p / reasoning_effort 必须记入真实标量，
    // 而非旧的 `Bool(true)` 存在性标志。
    let parsed: serde_json::Value = serde_json::json!({
        "model": "z-ai/glm-5.2",
        "messages": [{"role":"user","content":"hi"}],
        "stream": true,
        "max_tokens": 64000,
        "temperature": 0.3,
        "top_p": 0.9,
        "reasoning_effort": "high",
    });
    let s = super::body_summary(&Some(parsed.clone()));
    let v: serde_json::Value = serde_json::from_str(&s).unwrap();
    assert_eq!(
        v["max_tokens"], 64000,
        "max_tokens must be real int, got: {v}"
    );
    assert_eq!(
        v["temperature"], 0.3,
        "temperature must be real float, got: {v}"
    );
    assert_eq!(v["top_p"], 0.9, "top_p must be real float, got: {v}");
    assert_eq!(
        v["reasoning_effort"], "high",
        "reasoning_effort must be real string, got: {v}"
    );
    assert_eq!(v["model"], "z-ai/glm-5.2");
    assert_eq!(v["messages"], 1);
    assert_eq!(v["stream"], true);
}

#[test]
fn body_summary_non_scalar_value_keeps_presence_marker() {
    // U3：当一个参数取了对象/数组（非标量），我们无法精确记录真值，但仍要
    // 保留「该键存在」这一诊断信号 —— 用 `<present>` 占位，而非静默丢失。
    let parsed: serde_json::Value = serde_json::json!({
        "model": "m",
        "messages": [],
        "max_tokens": {"weird": true},
    });
    let s = super::body_summary(&Some(parsed));
    let v: serde_json::Value = serde_json::from_str(&s).unwrap();
    assert_eq!(
        v["max_tokens"], "<present>",
        "non-scalar must mark presence, got: {v}"
    );
}

#[test]
fn body_summary_omits_absent_fields() {
    let parsed: serde_json::Value = serde_json::json!({"model": "m", "messages": []});
    let s = super::body_summary(&Some(parsed));
    let v: serde_json::Value = serde_json::from_str(&s).unwrap();
    assert!(
        v.get("max_tokens").is_none(),
        "absent fields must not appear, got: {v}"
    );
    assert!(v.get("temperature").is_none());
}

// ==================== Retry-After 解析（H6）====================
#[test]
fn parse_retry_after_integer() {
    assert_eq!(parse_retry_after("120"), Some(120));
    assert_eq!(
        parse_retry_after("0"),
        Some(1),
        "0 应被 floor 到 1（上游给了头＝别立刻重打）"
    );
}

#[test]
fn parse_retry_after_fractional_ceils() {
    assert_eq!(parse_retry_after("120.5"), Some(121));
    assert_eq!(parse_retry_after("0.25"), Some(1), "0.25 ceil=1 而非 0");
}

#[test]
fn parse_retry_after_http_date_relative_to_now() {
    // 未来 2 分钟的 IMF-fixdate —— delta 应在 (60, 240] 区间内（留足时钟漂移）。
    let future = std::time::SystemTime::now() + Duration::from_secs(120);
    let s = httpdate::fmt_http_date(future);
    let parsed = parse_retry_after(&s).expect("HTTP-date 必须被解析");
    assert!(
        (60..=240).contains(&parsed),
        "未来 120s 的 delta 应在 60..=240，实际 {parsed}"
    );
}

#[test]
fn parse_retry_after_past_http_date_is_none_or_tiny() {
    // 远过去的 HTTP-date：delta 为负 → None（交调用方兜底），不会给一个巨大冷却。
    let past = std::time::SystemTime::now() - Duration::from_secs(86_400);
    let s = httpdate::fmt_http_date(past);
    assert_eq!(parse_retry_after(&s), None, "过去的 HTTP-date 应返回 None");
}

#[test]
fn parse_retry_after_garbage_is_none() {
    assert_eq!(parse_retry_after("not-a-date"), None);
    assert_eq!(parse_retry_after(""), None);
    assert_eq!(parse_retry_after("   "), None);
    assert_eq!(
        parse_retry_after("-5"),
        None,
        "负数/小数负值不应被当合法 delta"
    );
}
