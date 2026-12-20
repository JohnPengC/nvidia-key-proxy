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
    c.empty_shell_probe_before_retry = false;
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
    c.request_max_prompt_tokens = 1;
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
async fn one_retry_means_two_attempts() {
    let up = shell_server().await;
    let mut c = config(&up.uri());
    c.retry.max_retries = 1;
    c.empty_shell_retry_attempts = 1;
    let r = chat(&AppState::new(c), "a").await;
    assert_eq!(r.status(), 502);
    assert_eq!(up.received_requests().await.unwrap().len(), 2);
}
#[tokio::test]
async fn shell_diagnostics_exclude_content() {
    let up = shell_server().await;
    let r = chat(&AppState::new(config(&up.uri())), "a").await;
    assert_eq!(r.status(), 502);
    assert!(!String::from_utf8_lossy(r.body()).contains("secret prompt"));
}
#[tokio::test]
async fn breaker_only_affects_failing_model() {
    let up = shell_server().await;
    let mut c = config(&up.uri());
    c.circuit_breaker_threshold = 2;
    let state = AppState::new(c);
    for _ in 0..2 {
        assert_eq!(chat(&state, "a").await.status(), 502);
        assert_eq!(chat(&state, "b").await.status(), 200);
    }
    assert_eq!(chat(&state, "a").await.status(), 503);
    assert_eq!(up.received_requests().await.unwrap().len(), 4);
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
            Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"data: {\"choices\":[{}]}\n\n"))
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
    c.request_timeout_streaming_seconds = 1;
    c.concurrency_queue_timeout_ms = 30;
    c.concurrency_limit_per_model
        .insert(model.into(), if model == "queue" { 1 } else { 4 });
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
async fn gauge_counts_occupied_slots() {
    let (_state, r) = stalled_stream("gauge").await;
    let g = nvidia_key_proxy::metrics::concurrency_current().with_label_values(&["gauge"]);
    assert_eq!(g.get(), 1.);
    drop(r);
    tokio::time::timeout(Duration::from_secs(1), async {
        while g.get() != 0. {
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
async fn config_check_groups_aliases_and_reports_retirement() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[]})))
        .expect(1)
        .mount(&up)
        .await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(410))
        .expect(1)
        .mount(&up)
        .await;
    let tmp = std::env::temp_dir().join(format!("nvidia-check-{}.toml", std::process::id()));
    std::fs::write(&tmp,format!("listen_addr='127.0.0.1:0'\nbase_url='{}'\nallow_local_base_url=true\n[model_aliases]\nfirst='gone'\nsecond='gone'\n",up.uri())).unwrap();
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_nvidia-key-proxy"));
    let output = command
        .env_clear()
        .env("NVIDIA_CONFIG_PATH", &tmp)
        .env("NVIDIA_KEYS", KEY)
        .args(["--check-config", "--probe"])
        .kill_on_drop(true);
    let res = tokio::time::timeout(Duration::from_secs(3), output.output()).await;
    std::fs::remove_file(tmp).unwrap();
    let out = res.unwrap().unwrap();
    let s = String::from_utf8(out.stdout).unwrap();
    assert!(!out.status.success());
    for word in ["first", "second", "gone", "retired"] {
        assert!(s.contains(word), "{s}");
    }
    assert!(!s.contains(KEY));
}
#[test]
fn conflicting_caps_rejected() {
    let mut c = config("http://127.0.0.1:1");
    c.model_aliases.insert("alias".into(), "target".into());
    c.concurrency_limit_per_model.insert("alias".into(), 2);
    c.concurrency_limit_per_model.insert("target".into(), 3);
    assert!(c.validate().is_err());
}
#[tokio::test]
async fn retired_model_short_circuits_other_aliases() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(410).set_body_json(json!({"detail":"end of life"})))
        .mount(&up)
        .await;
    let mut c = config(&up.uri());
    c.model_aliases.insert("alias".into(), "retired".into());
    let state = AppState::new(c);
    assert_eq!(chat(&state, "alias").await.status(), 410);
    assert_eq!(chat(&state, "retired").await.status(), 410);
    assert_eq!(up.received_requests().await.unwrap().len(), 1);
}

#[test]
fn defaults_match_quick_start() {
    let defaults: Config = toml::from_str("").unwrap();
    let sample: Config = toml::from_str(include_str!("../config.toml.example")).unwrap();
    assert_eq!(
        defaults.request_timeout_seconds,
        sample.request_timeout_seconds
    );
    assert_eq!(defaults.listen_addr, sample.listen_addr);
    let code = include_str!("../README.md")
        .split("```toml")
        .nth(1)
        .unwrap()
        .split("```")
        .next()
        .unwrap();
    let quick: Config = toml::from_str(&code.replace(
        "request_timeout_seconds = 600",
        "request_timeout_seconds = 131",
    ))
    .unwrap();
    assert_eq!(quick.request_timeout_seconds, 131);
}
#[tokio::test]
async fn tool_schema_is_counted_before_forwarding() {
    let mut c = config("http://127.0.0.1:1");
    c.request_max_prompt_tokens = 100;
    let state = AppState::new(c);
    let body = json!({"model":"tool","messages":[],"tools":[{"type":"function","function":{"name":"f","description":"a".repeat(1000)}}]});
    let r = request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&body)
        .reply(&build_routes(&state))
        .await;
    assert_eq!(r.status(), 413);
}
#[tokio::test]
async fn liveness_is_independent_of_readiness() {
    let state = AppState::new(config("http://127.0.0.1:1"));
    let filter = build_routes(&state);
    assert_eq!(request().path("/live").reply(&filter).await.status(), 204);
    assert_eq!(request().path("/health").reply(&filter).await.status(), 503);
}
#[tokio::test]
async fn queue_timeout_keeps_tokens() {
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
    let mut c = config(&up.uri());
    c.model_aliases
        .insert("client".into(), "text_metric".into());
    let state = AppState::new(c);
    let r = request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({"model":"client","stream":true}))
        .reply(&build_routes(&state))
        .await;
    assert_eq!(r.status(), 200);
    assert!(state
        .metrics
        .render()
        .contains("proxy_first_text_seconds_count{model=\"text_metric\"} 1"));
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

#[tokio::test]
async fn shrink_counts_live_streams_across_reloads() {
    let (state, first) = stalled_stream("resize").await;
    let client = reqwest::Client::new();
    let url = first.url().clone();
    let stream = || {
        client
            .post(url.clone())
            .json(&json!({"model":"resize","stream":true}))
            .send()
    };
    let mut second = stream().await.unwrap();
    assert!(second.chunk().await.unwrap().is_some());
    let mut c = state.config.clone();
    c.concurrency_limit_per_model.insert("resize".into(), 1);
    state.reload(c.clone()).await.unwrap();
    let wait_for = |n: u64| {
        let pool = state.key_pool.clone();
        tokio::time::timeout(Duration::from_secs(1), async move {
            while pool.snapshot().await[0]["in_flight"] != n {
                tokio::task::yield_now().await;
            }
        })
    };
    assert_eq!(stream().await.unwrap().status(), 503);
    drop(first);
    wait_for(1).await.unwrap();
    assert_eq!(stream().await.unwrap().status(), 503);
    drop(second);
    wait_for(0).await.unwrap();
    let third = stream().await.unwrap();
    assert_eq!(third.status(), 200);
    c.concurrency_limit_per_model.clear();
    state.reload(c.clone()).await.unwrap();
    let fourth = stream().await.unwrap();
    assert_eq!(fourth.status(), 200);
    c.concurrency_limit_per_model.insert("resize".into(), 2);
    state.reload(c).await.unwrap();
    assert_eq!(stream().await.unwrap().status(), 503);
}
