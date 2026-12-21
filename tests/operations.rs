#[path = "operations/preflight.rs"]
mod preflight;
use nvidia_key_proxy::{build_routes, AppState, Config};
use serde_json::{json, Value};
use warp::test::request;
use wiremock::{matchers, Mock, MockServer, ResponseTemplate};
const KEY: &str = "nvapi-local-operations";
fn cfg(url: &str) -> Config {
    cfg_with_rules(url, "")
}
fn cfg_with_rules(url: &str, rules: &str) -> Config {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| std::env::set_var("FAILURE_LOG_DISABLE", "1"));
    let mut c: Config = toml::from_str(&format!(
        r#"
        allow_local_base_url=true
        [retry]
        max_retries=1
    {rules}"#,
    ))
    .unwrap();
    c.keys = vec![KEY.into()];
    c.base_url = url.into();
    c
}
async fn upstream(status: u16) -> MockServer {
    let up = MockServer::start().await;
    {
        let (name, code) = ("chat", status);
        let body = if code == 200 {
            json!({"model":name,"choices":[{"message":{"content":"ok"}}]})
        } else {
            json!({"error":{"message":"unavailable"}})
        };
        Mock::given(matchers::body_partial_json(json!({"model":name})))
            .respond_with(ResponseTemplate::new(code).set_body_json(body))
            .mount(&up)
            .await;
    }
    up
}
fn chat() -> warp::test::RequestBuilder {
    request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({
            "model":"chat",
            "max_tokens":512,
            "messages":[{"role":"user","content":"private-example"}]
        }))
}
#[tokio::test]
async fn dashboard_is_protected_and_never_contains_keys() {
    let mut c = cfg("http://127.0.0.1:1");
    c.auth.admin_token = "admin-secret".into();
    let state = AppState::new(c);
    let routes = build_routes(&state);
    assert_eq!(
        request().path("/dashboard").reply(&routes).await.status(),
        200
    );
    assert_eq!(
        request()
            .path("/dashboard/api")
            .reply(&routes)
            .await
            .status(),
        401
    );
    let r = request()
        .path("/dashboard/api")
        .header("authorization", "Bearer admin-secret")
        .reply(&routes)
        .await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["cache-control"], "no-store");
    let data = serde_json::from_slice::<Value>(r.body()).unwrap();
    assert_eq!(data["keys"]["active"], 1);
    assert_eq!(data["pool"].as_array().unwrap().len(), 1);
    assert!(!data.to_string().contains("admin-secret"));
    assert!(!data.to_string().contains(KEY));
}

#[tokio::test]
async fn reload_retains_cooling_keys_and_rotates_membership() {
    let mut c = cfg("http://127.0.0.1:1");
    let state = AppState::new(c.clone());
    state.key_pool.mark_bad(KEY, Some(60)).await;
    c.keys.push("nvapi-local-rotated".into());
    state.reload(c.clone()).await.unwrap();
    assert_eq!(state.key_pool.count_states().await, (1, 1, 0, 0));
    c.keys.remove(0);
    state.reload(c).await.unwrap();
    assert_eq!(state.key_pool.count_states().await, (1, 0, 0, 0));
}
#[tokio::test]
async fn dashboard_requires_loopback_without_auth() {
    let mut c = cfg("http://127.0.0.1:1");
    c.listen_addr = "0.0.0.0:8888".into();
    c.auth.allow_unauthenticated_public = true;
    let state = AppState::new(c);
    let routes = build_routes(&state);
    let r = request()
        .path("/dashboard/api")
        .remote_addr("192.0.2.8:4444".parse().unwrap())
        .reply(&routes)
        .await;
    assert_eq!(r.status(), 404);
}

#[tokio::test]
async fn no_model_replay_after_sse_commit() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("POST")).respond_with(ResponseTemplate::new(200)
        .set_body_raw("data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\ndata: {\"error\":{\"code\":503}}\n\n","text/event-stream")).mount(&up).await;
    let state = AppState::new(cfg(&up.uri()));
    let routes = build_routes(&state);
    let r = request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({"model":"chat","stream":true}))
        .reply(&routes)
        .await;
    assert_eq!(r.status(), 200);
    assert!(!r.headers().contains_key("x-proxy-failover"));
    let stats = request()
        .header("host", "localhost")
        .remote_addr("127.0.0.1:1234".parse().unwrap())
        .path("/dashboard/api")
        .reply(&routes)
        .await;
    let data: Value = serde_json::from_slice(stats.body()).unwrap();
    assert_eq!(data["stats"]["sse"]["upstream_error"], 1);
    assert_eq!(up.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn release_binary_watches_file_and_keeps_last_good_config() {
    use std::time::Duration;
    let up = upstream(200).await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&up)
        .await;
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let dir =
        std::env::temp_dir().join(format!("nvidia-ops-{}-{}", std::process::id(), addr.port()));
    std::fs::create_dir(&dir).unwrap();
    let file = dir.join("config.toml");
    let config=format!("listen_addr='{addr}'\nbase_url='{}'\nallow_local_base_url=true\n[timeout]\nrequest_seconds=123\n",up.uri());
    std::fs::write(&file, &config).unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_nvidia-key-proxy"))
        .current_dir(&dir)
        .env_clear()
        .env("NVIDIA_KEYS", KEY)
        .env("FAILURE_LOG_DISABLE", "1")
        .env("RUST_LOG", "error")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let wait = |status: &'static str| {
        let client = client.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(6), async {
                loop {
                    if let Ok(r) = client
                        .get(format!("http://{addr}/dashboard/api"))
                        .send()
                        .await
                    {
                        let v = r.json::<Value>().await.unwrap();
                        if v["config"]["status"] == status {
                            return v;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .expect("dashboard should reflect file changes")
        }
    };
    assert_eq!(wait("active").await["keys"]["active"], 1);
    std::fs::write(&file, "[bad").unwrap();
    let failed = wait("invalid").await;
    assert_eq!(failed["config"]["version"], 1);
    assert_eq!(failed["keys"]["active"], 1);
    std::fs::write(&file, config.replace("123", "124")).unwrap();
    let updated = wait("active").await;
    assert_eq!(updated["config"]["version"], 2);
    assert_eq!(updated["keys"]["active"], 1);
    let r = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .json(&json!({"model":"chat","messages":[]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    child.kill().await.unwrap();
    std::fs::remove_file(file).unwrap();
    std::fs::remove_dir(dir).unwrap();
}
#[tokio::test]
async fn explicit_wait_survives_local_cap_on_auth_quota_and_server_errors() {
    for status in [401, 403, 429, 500, 502, 503, 504] {
        let up = MockServer::start().await;
        Mock::given(matchers::method("POST"))
            .respond_with(ResponseTemplate::new(status).insert_header("retry-after", "1200"))
            .mount(&up)
            .await;
        let mut c = cfg(&up.uri());
        c.cooldown.base_seconds = 1;
        c.cooldown.max_seconds = 2;
        let state = AppState::new(c);
        let routes = build_routes(&state);
        let first = chat().reply(&routes).await;
        assert_eq!(first.status(), status);
        assert_eq!(first.headers()["retry-after"], "1200");
        let second = chat().reply(&routes).await;
        assert_eq!(second.status(), 503, "after {status}");
        let remaining = second.headers()["retry-after"]
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert!(remaining > 1190, "after {status}");
        assert_eq!(up.received_requests().await.unwrap().len(), 1);
    }
}
