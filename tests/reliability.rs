use futures_util::StreamExt;
use nvidia_key_proxy::{build_routes, AppState, Config};
use serde_json::{json, Value};
use std::time::Duration;
use warp::{test::request, Filter, Reply};
use wiremock::{matchers, Mock, MockServer, ResponseTemplate};

const KEY: &str = "nvapi-local-only";
fn config(base: &str) -> Config {
    static LOG: std::sync::Once = std::sync::Once::new();
    LOG.call_once(|| std::env::set_var("FAILURE_LOG_DISABLE", "1"));
    let mut c: Config = toml::from_str("").unwrap();
    c.keys = vec![KEY.into()];
    c.base_url = base.into();
    c.allow_local_base_url = true;
    c.retry.max_retries = 0;
    c.rate_limiter.burst = 20;
    c
}

async fn chat(state: &AppState, model: &str) -> warp::http::Response<bytes::Bytes> {
    request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({"model":model,"messages":[{"role":"user","content":"secret prompt"}]}))
        .reply(&build_routes(state))
        .await
}

#[test]
fn defaults_are_local() {
    let c: Config = toml::from_str("").unwrap();
    assert!(c
        .listen_addr
        .parse::<std::net::SocketAddr>()
        .unwrap()
        .ip()
        .is_loopback());
}
#[tokio::test]
async fn auth_precedes_buffering() {
    let mut c = config("http://127.0.0.1:1");
    c.auth.enabled = true;
    c.auth.bearer_token = "only-me".into();
    c.request_body_max_bytes = 1;
    assert_eq!(chat(&AppState::new(c), "m").await.status(), 401);
}
#[tokio::test]
async fn preflight_does_not_spend_tokens() {
    let mut c = config("http://127.0.0.1:1");
    c.rate_limiter.burst = 1;
    c.rate_limiter.token_wait_ms = 0;
    c.request_body_max_bytes = 1;
    let state = AppState::new(c);
    for _ in 0..2 {
        assert_eq!(chat(&state, "m").await.status(), 413);
    }
    assert_eq!(state.key_pool.snapshot().await[0]["available_tokens"], 1.0);
}
#[tokio::test]
async fn cooldown_survives_probe_and_late_success() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&up)
        .await;
    let state = AppState::new(config(&up.uri()));
    state.key_pool.mark_bad(KEY, Some(60)).await;
    state.health_checker.run_startup().await;
    state.key_pool.mark_good(KEY).await;
    assert_eq!(state.key_pool.snapshot().await[0]["state"], "cooling");
}
#[tokio::test]
async fn unavailable_returns_retry_hint() {
    let state = AppState::new(config("http://127.0.0.1:1"));
    state.key_pool.mark_bad(KEY, Some(60)).await;
    let r = chat(&state, "m").await;
    assert_eq!(r.status(), 503);
    assert!(
        r.headers()["retry-after"]
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            >= 59
    );
    assert!(
        serde_json::from_slice::<Value>(r.body()).unwrap()["error"]["client_req_id"].is_string()
    );
}
#[tokio::test]
async fn connection_failure_is_bad_gateway() {
    let state = AppState::new(config("http://127.0.0.1:1"));
    let r = chat(&state, "m").await;
    assert_eq!(r.status(), 502);
    assert_eq!(
        serde_json::from_slice::<Value>(r.body()).unwrap()["error"]["type"],
        "bad_gateway"
    );
}
async fn shell_server() -> MockServer {
    let up = MockServer::start().await;
    Mock::given(matchers::body_partial_json(json!({"model":"a"})))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"created":0,"choices":[],"usage":null,"id":""})),
        )
        .mount(&up)
        .await;
    Mock::given(matchers::body_partial_json(json!({"model":"b"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"choices":[{}]})))
        .mount(&up)
        .await;
    up
}
#[tokio::test]
async fn shell_diagnostics_exclude_content() {
    let up = shell_server().await;
    let r = chat(&AppState::new(config(&up.uri())), "a").await;
    assert_eq!(r.status(), 502);
    assert!(!String::from_utf8_lossy(r.body()).contains("secret prompt"));
}
#[tokio::test]
async fn cancellation_while_waiting_for_token_releases_load() {
    let mut c = config("http://127.0.0.1:1");
    c.rate_limiter.burst = 1;
    c.rate_limiter.token_wait_ms = 5000;
    let state = AppState::new(c);
    assert!(state.key_pool.try_consume_token_for_key(KEY, 0).await);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), chat(&state, "a"))
            .await
            .is_err()
    );
    assert_eq!(state.key_pool.snapshot().await[0]["in_flight"], 0);
}

async fn stalled_stream(model: &str) -> (AppState, reqwest::Response) {
    let upstream = warp::any().map(|| {
        let first = futures_util::stream::once(async {
            Ok::<_, std::io::Error>(bytes::Bytes::from_static(
                b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n",
            ))
        });
        let body = warp::reply::stream(first.chain(futures_util::stream::pending()))
            .into_response()
            .into_body();
        warp::http::Response::builder()
            .header("content-type", "text/event-stream")
            .body(body)
            .unwrap()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(warp::serve(upstream).incoming(listener).run());
    let mut c = config(&format!("http://{addr}"));
    c.timeout.stream_idle_seconds = 1;
    c.max_concurrency_per_key = 1;
    let state = AppState::new(c);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(warp::serve(build_routes(&state)).incoming(listener).run());
    let mut r = reqwest::Client::new()
        .post(format!("http://{addr}/v1/chat/completions"))
        .json(&json!({"stream":true,"model":model}))
        .send()
        .await
        .unwrap();
    assert!(r.chunk().await.unwrap().is_some());
    (state, r)
}
#[tokio::test]
async fn stream_owns_key_until_disconnect() {
    let (state, r) = stalled_stream("held").await;
    assert_eq!(state.key_pool.snapshot().await[0]["in_flight"], 1);
    drop(r);
    tokio::time::timeout(Duration::from_secs(1), async {
        while state.key_pool.snapshot().await[0]["in_flight"] != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn idle_stream_terminates_without_replay() {
    let (state, mut r) = stalled_stream("idle").await;
    let next = tokio::time::timeout(Duration::from_secs(2), r.chunk())
        .await
        .expect("stream idle timeout");
    assert!(next.is_err());
    assert_eq!(state.key_pool.snapshot().await[0]["in_flight"], 0);
}

#[tokio::test]
async fn retired_model_short_circuits_repeat_calls() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(410).set_body_json(json!({"detail":"end of life"})))
        .mount(&up)
        .await;
    let c = config(&up.uri());
    let state = AppState::new(c);
    assert_eq!(chat(&state, "retired").await.status(), 410);
    assert_eq!(chat(&state, "retired").await.status(), 410);
    assert_eq!(up.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn liveness_is_independent_of_readiness() {
    let state = AppState::new(config("http://127.0.0.1:1"));
    let filter = build_routes(&state);
    assert_eq!(request().path("/live").reply(&filter).await.status(), 204);
    assert_eq!(request().path("/health").reply(&filter).await.status(), 503);
}
#[tokio::test]
async fn busy_key_keeps_tokens() {
    let (state, first) = stalled_stream("queue").await;
    let before = state.key_pool.snapshot().await[0]["available_tokens"]
        .as_f64()
        .unwrap();
    assert_eq!(chat(&state, "queue").await.status(), 503);
    let after = state.key_pool.snapshot().await[0]["available_tokens"]
        .as_f64()
        .unwrap();
    assert!(after >= before);
    drop(first);
}
#[tokio::test]
async fn first_text_metric_ignores_reasoning_and_counts_once() {
    let up = MockServer::start().await;
    let sse="data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"r\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"b\"}}]}\n\ndata: [DONE]\n\n";
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(sse, "text/event-stream"))
        .mount(&up)
        .await;
    let c = config(&up.uri());
    let state = AppState::new(c);
    let r = request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({"model":"text_metric","stream":true}))
        .reply(&build_routes(&state))
        .await;
    assert_eq!(r.status(), 200);
    let r = request()
        .header("host", "localhost")
        .remote_addr("127.0.0.1:1234".parse().unwrap())
        .path("/dashboard/api")
        .reply(&build_routes(&state))
        .await;
    let data: Value = serde_json::from_slice(r.body()).unwrap();
    assert_eq!(data["models"]["text_metric"]["text"]["count"], 1);
    assert!(data["stats"]["first_text_seconds"].is_number());
}

#[tokio::test]
async fn truncated_json_before_commit_returns_gateway_error() {
    let upstream = warp::any().map(|| {
        let first = futures_util::stream::once(async {
            Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"{\"choices\":["))
        });
        let end = futures_util::stream::once(async {
            tokio::time::sleep(Duration::from_millis(40)).await;
            Err(std::io::Error::other("truncated"))
        });
        let body = warp::reply::stream(first.chain(end))
            .into_response()
            .into_body();
        warp::http::Response::builder()
            .header("content-type", "application/json")
            .body(body)
            .unwrap()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(warp::serve(upstream).incoming(listener).run());
    let state = AppState::new(config(&format!("http://{addr}")));
    let r = chat(&state, "m").await;
    assert_eq!(r.status(), 502);
    assert_eq!(state.key_pool.snapshot().await[0]["in_flight"], 0);
}

#[test]
fn public_listeners_require_auth_or_an_explicit_opt_in() {
    let mut c = config("https://integrate.api.nvidia.com");
    assert!(c.validate().is_ok());
    for addr in ["0.0.0.0:8888", "[::]:8888"] {
        c.listen_addr = addr.into();
        assert!(c.validate().is_err());
    }
    c.auth = toml::from_str("allow_unauthenticated_public = true").unwrap();
    assert!(c.validate().is_ok());
    c.auth = toml::from_str("enabled=true\nbearer_token='secret-local'").unwrap();
    assert!(c.validate().is_ok());
}
