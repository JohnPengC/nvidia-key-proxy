use serde_json::{json, Value};
use wiremock::{matchers, Mock, MockServer, ResponseTemplate};
async fn cli(config: &str, args: &[&str], keys: bool) -> std::process::Output {
    let tmp = std::env::temp_dir().join(format!(
        "compat-{}-{}.toml",
        std::process::id(),
        fastrand::u64(..)
    ));
    std::fs::write(&tmp, config).unwrap();
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_nvidia-key-proxy"));
    cmd.env_clear().env("NVIDIA_CONFIG_PATH", &tmp).args(args);
    if keys {
        cmd.env("NVIDIA_KEYS", "nvapi-local-first,nvapi-local-next");
    }
    let res = cmd.kill_on_drop(true).output().await.unwrap();
    std::fs::remove_file(tmp).unwrap();
    for bytes in [&res.stdout, &res.stderr] {
        assert!(!String::from_utf8_lossy(bytes).contains("nvapi-local"));
    }
    res
}
#[test]
fn error_samples_distinguish_account_from_path() {
    let cases: Vec<(u16, Value, String)> =
        serde_json::from_str(include_str!("fixtures/nvidia/errors.json")).unwrap();
    for (code, body, expected) in cases {
        assert_eq!(
            nvidia_key_proxy::catalog::classify(
                reqwest::StatusCode::from_u16(code).unwrap(),
                &serde_json::to_vec(&body).unwrap()
            ),
            expected
        );
    }
}
use nvidia_key_proxy::{build_routes, AppState, Config};
use warp::test::request;
fn config(up: &MockServer, extra: &str) -> Config {
    let cfg:Config=toml::from_str(&format!("base_url='{}'\nallow_local_base_url=true\nkeys=['nvapi-local-first','nvapi-local-second']\n\n{extra}",up.uri())).unwrap();
    cfg.validate().unwrap();
    cfg
}
fn chat() -> warp::test::RequestBuilder {
    request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({"model":"chat","stream":true}))
}
#[tokio::test]
async fn aggregate_limits_survive_reload_and_do_not_spend_single_key_tokens_on_rejection() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"choices":[{}]})))
        .mount(&up)
        .await;
    let mut cfg=config(&up,"[rate_limiter]\nqps_per_key=0.001\nburst=4\ntoken_wait_ms=0\nqps_total=0.001\nburst_total=1");
    let state = AppState::new(cfg.clone());
    let routes = build_routes(&state);
    assert_eq!(chat().reply(&routes).await.status(), 200);
    cfg.timeout.request_seconds = 90;
    state.reload(cfg).await.unwrap();
    let r = chat().reply(&routes).await;
    assert_eq!(r.status(), 429);
    assert!(
        r.headers()["retry-after"]
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 990
    );
    let tokens: f64 = state
        .key_pool
        .snapshot()
        .await
        .iter()
        .map(|v| v["available_tokens"].as_f64().unwrap())
        .sum();
    assert!((7.0..7.1).contains(&tokens));
    assert_eq!(up.received_requests().await.unwrap().len(), 1);
}
#[tokio::test]
async fn local_header_timeout_also_applies_without_backups() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(2)))
        .mount(&up)
        .await;
    let cfg = config(&up, "");
    let state = AppState::new(cfg.clone());
    let next = config(&up, "[timeout]\nresponse_headers_seconds=1");
    state.reload(next).await.unwrap();
    let routes = build_routes(&state);
    let response = chat().reply(&routes).await;
    assert_eq!(response.status(), 504);
    let body: Value = serde_json::from_slice(response.body()).unwrap();
    assert_eq!(body["error"]["type"], "model_timeout");
    assert_eq!(up.received_requests().await.unwrap().len(), 1);
    let dashboard = request()
        .path("/dashboard/api")
        .header("host", "localhost")
        .remote_addr("127.0.0.1:1234".parse().unwrap())
        .reply(&routes)
        .await;
    let data: Value = serde_json::from_slice(dashboard.body()).unwrap();
    assert_eq!(data["stats"]["events"]["model_timeout"], 1);
    let model = &data["models"]["chat"];
    assert_eq!(model["attempts"], 1);
    assert_eq!(model["headers"]["count"], 0);
}
#[tokio::test]
async fn grouped_keys_share_their_budget_without_draining_other_groups() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"choices":[{}]})))
        .mount(&up)
        .await;
    let cfg=config(&up,"[rate_limiter]\nqps_per_key=0\ntoken_wait_ms=0\nqps_total=0.001\nburst_total=3\n[rate_limiter.groups.a]\nkey_indices=[1]\nqps=0.001\nburst=1\n[rate_limiter.groups.b]\nkey_indices=[2]\nqps=0.001\nburst=1");
    let state = AppState::new(cfg);
    let routes = build_routes(&state);
    for expected in [200, 200, 429] {
        assert_eq!(chat().reply(&routes).await.status(), expected);
    }
    assert_eq!(up.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn cancelled_quota_wait_releases_load() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"choices":[{}]})))
        .mount(&up)
        .await;
    let cfg=config(&up,"[rate_limiter]\nqps_per_key=0.001\nburst=3\ntoken_wait_ms=5000\nqps_total=0.001\nburst_total=1");
    let state = AppState::new(cfg);
    let routes = build_routes(&state);
    assert_eq!(chat().reply(&routes).await.status(), 200);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), chat().reply(&routes))
            .await
            .is_err()
    );
    let snapshot = state.key_pool.snapshot().await;
    assert!(snapshot.iter().all(|v| v["in_flight"] == 0));
    assert!(
        snapshot
            .iter()
            .map(|v| v["available_tokens"].as_f64().unwrap())
            .sum::<f64>()
            >= 5.
    );
    assert_eq!(up.received_requests().await.unwrap().len(), 1);
}

#[test]
fn invalid_groups_fail_validation() {
    for indices in ["[0]", "[1,1]", "[3]", "[]"] {
        let cfg:Config=toml::from_str(&format!("keys=['local-credential-1','local-credential-2']\n[rate_limiter.groups.team]\nkey_indices={indices}\nqps=1\nburst=2")).unwrap();
        assert!(cfg.validate().is_err());
    }
}

#[tokio::test]
async fn check_keys_calls_only_catalog_and_redacts_keys() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .and(matchers::path("/v1/models"))
        .respond_with(ResponseTemplate::new(200))
        .expect(2)
        .mount(&up)
        .await;
    let c = format!("base_url='{}'\nallow_local_base_url=true", up.uri());
    assert!(cli(&c, &["--check-config"], true).await.status.success());
    assert!(up.received_requests().await.unwrap().is_empty());
    assert!(cli(&c, &["--check-keys"], true).await.status.success());
    assert_eq!(up.received_requests().await.unwrap().len(), 2);
    assert!(!cli("[model_aliases]\nchat='x'", &["--check-config"], true)
        .await
        .status
        .success());
}
