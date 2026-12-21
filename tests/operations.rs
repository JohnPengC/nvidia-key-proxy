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
        [model_aliases]
        chat="main"
        [model_fallbacks]
        main=["backup","third"]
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
    for (name, code) in [("main", status), ("backup", 200), ("third", 200)] {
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
async fn failover_respects_target_and_skips_retired() {
    let up = upstream(410).await;
    let mut c = cfg(&up.uri());
    c.empty_shell_pre_clamp_max_tokens
        .insert("backup".into(), 128);
    let state = AppState::new(c);
    let routes = build_routes(&state);
    for _ in 0..2 {
        let r = chat().reply(&routes).await;
        assert_eq!(r.status(), 200);
        assert_eq!(r.headers()["x-proxy-model"], "backup");
        assert_eq!(r.headers()["x-proxy-failover"], "1");
    }
    let calls = up.received_requests().await.unwrap();
    assert_eq!(calls.len(), 3);
    for call in &calls[1..] {
        let v = call.body_json::<Value>().unwrap();
        assert_eq!(v["model"], "backup");
        assert_eq!(v["max_tokens"], 128);
        assert_eq!(v["messages"][0]["content"], "private-example");
    }
}
#[tokio::test]
async fn capacity_errors_fail_over_but_client_and_quota_errors_do_not() {
    for code in [400, 401, 403, 404, 429, 503, 504] {
        let up = upstream(code).await;
        let mut c = cfg(&up.uri());
        c.probe_before_503_retry = false;
        let state = AppState::new(c);
        let r = chat().reply(&build_routes(&state)).await;
        assert_eq!(r.status(), if code >= 500 { 200 } else { code });
        assert_eq!(
            up.received_requests().await.unwrap().len(),
            if code >= 500 || code == 401 { 2 } else { 1 }
        );
    }
}
#[tokio::test]
async fn max_retries_and_prompt_cap_apply_across_models() {
    for retries in [0, 1] {
        let up = upstream(410).await;
        let mut c = cfg(&up.uri());
        c.retry.max_retries = retries;
        c.request_max_prompt_tokens_per_model
            .insert("backup".into(), 1);
        let state = AppState::new(c);
        let r = chat().reply(&build_routes(&state)).await;
        assert_eq!(r.status(), if retries == 0 { 410 } else { 200 });
        if retries == 1 {
            assert_eq!(r.headers()["x-proxy-model"], "third");
        }
        assert_eq!(
            up.received_requests().await.unwrap().len(),
            retries as usize + 1
        );
    }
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
    assert_eq!(data["routes"][0]["fallbacks"][0], "backup");
    assert!(!data.to_string().contains("admin-secret"));
    assert!(!data.to_string().contains(KEY));
}

#[tokio::test]
async fn existing_routes_pick_up_valid_reloads_and_retain_last_good() {
    let up = upstream(400).await;
    let mut c = cfg(&up.uri());
    let state = AppState::new(c.clone());
    let routes = build_routes(&state);
    assert_eq!(chat().reply(&routes).await.status(), 400);
    c.model_aliases.insert("chat".into(), "backup".into());
    state.reload(c.clone()).await.unwrap();
    assert_eq!(chat().reply(&routes).await.status(), 200);
    let mut invalid = c.clone();
    invalid
        .model_fallbacks
        .insert("backup".into(), vec!["backup".into()]);
    assert!(state.reload(invalid).await.is_err());
    c.listen_addr = "127.0.0.1:9912".into();
    c.model_aliases.clear();
    assert!(state.reload(c).await.is_err());
    assert_eq!(chat().reply(&routes).await.status(), 200);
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
async fn per_model_header_timeout_preserves_budget_for_backup() {
    let up = MockServer::start().await;
    for (model, ms) in [("main", 3000), ("backup", 0)] {
        Mock::given(matchers::body_partial_json(json!({"model":model})))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(std::time::Duration::from_millis(ms))
                    .set_body_json(json!({"choices":[{"message":{"content":"ok"}}]})),
            )
            .mount(&up)
            .await;
    }
    let mut c = cfg(&up.uri());
    c.model_fallback_timeout_seconds = 1;
    let state = AppState::new(c);
    let r = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        chat().reply(&build_routes(&state)),
    )
    .await
    .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-proxy-model"], "backup");
    assert_eq!(up.received_requests().await.unwrap().len(), 2);
}
#[tokio::test]
async fn open_model_circuit_skips_to_backup_but_not_for_retry_after() {
    let up = upstream(504).await;
    let mut c = cfg(&up.uri());
    c.circuit_breaker_threshold = 1;
    let state = AppState::new(c);
    let routes = build_routes(&state);
    for _ in 0..2 {
        assert_eq!(chat().reply(&routes).await.status(), 200);
    }
    assert_eq!(up.received_requests().await.unwrap().len(), 3);
    let limited = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(503).insert_header("retry-after", "60"))
        .mount(&limited)
        .await;
    let state = AppState::new(cfg(&limited.uri()));
    assert_eq!(chat().reply(&build_routes(&state)).await.status(), 503);
    assert_eq!(limited.received_requests().await.unwrap().len(), 1);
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
    assert_eq!(r.headers()["x-proxy-failover"], "0");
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
    let up = upstream(400).await;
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
    let config=format!("listen_addr='{addr}'\nbase_url='{}'\nallow_local_base_url=true\n[model_aliases]\nchat='main'\n",up.uri());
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
    assert_eq!(wait("active").await["routes"][0]["model"], "main");
    std::fs::write(&file, "[bad").unwrap();
    let failed = wait("invalid").await;
    assert_eq!(failed["config"]["version"], 1);
    assert_eq!(failed["routes"][0]["model"], "main");
    std::fs::write(&file, config.replace("main", "backup")).unwrap();
    let updated = wait("active").await;
    assert_eq!(updated["config"]["version"], 2);
    assert_eq!(updated["routes"][0]["model"], "backup");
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
async fn backup_must_share_total_attempt_budget() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(504))
        .mount(&up)
        .await;
    let state = AppState::new(cfg(&up.uri()));
    let r = chat().reply(&build_routes(&state)).await;
    assert_eq!(r.status(), 504);
    assert_eq!(r.headers()["x-proxy-model"], "backup");
    assert_eq!(up.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn compatible_backup_uses_the_last_attempt_and_reload_can_rule_it_out() {
    let up = upstream(503).await;
    let config = |rules: &str| {
        let mut c = cfg_with_rules(&up.uri(), rules);
        c.probe_before_503_retry = false;
        c
    };
    let rules = "[model_capabilities.backup]\ntools=false";
    let c = config(rules);
    let state = AppState::new(c.clone());
    let routes = build_routes(&state);
    let body = json!({"model":"chat","tools":[{"type":"function","function":{"name":"ping","description":"ping","parameters":{"type":"object"}}}]});
    let send = || {
        request()
            .method("POST")
            .path("/v1/chat/completions")
            .json(&body)
    };
    let r = send().reply(&routes).await;
    assert_eq!(r.headers()["x-proxy-model"], "third");
    let calls = up.received_requests().await.unwrap();
    assert_eq!(calls.len(), 2);
    for call in &calls {
        assert_eq!(call.body_json::<Value>().unwrap()["tools"], body["tools"]);
    }
    let c = config(&format!("{rules}\n[model_capabilities.third]\ntools=false"));
    state.reload(c).await.unwrap();
    let r = send().reply(&routes).await;
    assert_eq!(r.status(), 503);
    assert_eq!(up.received_requests().await.unwrap().len(), 3);
    assert_eq!(
        chat().reply(&routes).await.headers()["x-proxy-model"],
        "backup"
    );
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
