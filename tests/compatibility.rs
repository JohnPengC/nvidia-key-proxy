use serde_json::{json, Value};
use wiremock::{matchers, Mock, MockServer, ResponseTemplate};
const CFG: &str = r#"
model_fallback_timeout_seconds=12
[retry]
max_retries=1
[model_aliases]
chat="main"
other="main"
[model_fallbacks]
main=["backup","third"]
[model_capabilities.backup]
tools=false
[request_max_prompt_tokens_per_model]
chat=15000
third=14000
"#;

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
#[tokio::test]
async fn preview_is_offline_and_skips_incompatible_models() {
    let args = [
        "--explain-route",
        "chat",
        "--requires",
        "tools,streaming",
        "--prompt-tokens",
        "12000",
        "--json",
    ];
    let out = cli(CFG, &args, false).await;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let plan: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(plan["order"], json!(["main", "third"]));
    assert_eq!(plan["targets"][1]["skip"], "tools");
    assert_eq!(plan["targets"][0]["header_timeout_seconds"], 12);
    let mut args = args;
    args[5] = "14000";
    let plan: Value = serde_json::from_slice(&cli(CFG, &args, false).await.stdout).unwrap();
    assert_eq!(plan["order"], json!(["main"]));
    assert_eq!(plan["targets"][0]["header_timeout_seconds"], 0);
    args[5] = "15000";
    let out = cli(CFG, &args, false).await;
    assert!(!out.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["order"],
        json!([])
    );
}
#[tokio::test]
async fn probes_limit_calls_and_verify_streaming_tools() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[{"id":"main"}]})))
        .mount(&up)
        .await;
    Mock::given(matchers::method("POST"))
        .respond_with(|r: &wiremock::Request| {
            let body = r.body_json::<Value>().unwrap();
            let data = if body["tools"].is_array() {
                include_str!("fixtures/nvidia/tools.sse")
            } else {
                include_str!("fixtures/nvidia/stream.sse")
            };
            ResponseTemplate::new(200).set_body_raw(data, "text/event-stream")
        })
        .mount(&up)
        .await;
    let cfg = format!(
        "base_url='{}'\nallow_local_base_url=true\n{}",
        up.uri(),
        CFG.replace(",\"third\"", "")
    );
    let mut args = [
        "--check-config",
        "--probe",
        "--checks",
        "stream,tools",
        "--max-probe-requests",
        "3",
        "--key-index",
        "2",
        "--json",
    ];
    assert!(!cli(&cfg, &args, true).await.status.success());
    assert!(up.received_requests().await.unwrap().is_empty());
    args[5] = "4";
    let out = cli(&cfg, &args, true).await;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["planned_requests"], 4);
    let results = report["results"].as_array().unwrap();
    assert_eq!(results.len(), 4);
    assert!(results.iter().all(|r| r["result"] == "ok"
        && r["done"] == true
        && r["usage"]["total_tokens"].is_number()));
    assert!(!String::from_utf8_lossy(&out.stdout).contains("hidden"));
    let requests = up.received_requests().await.unwrap();
    assert_eq!(requests.len(), 5);
    for req in &requests[1..] {
        assert!(req
            .headers
            .iter()
            .any(|(k, v)| k.as_str() == "authorization" && v == "Bearer nvapi-local-next"));
    }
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
    let cfg:Config=toml::from_str(&format!("base_url='{}'\nallow_local_base_url=true\nkeys=['nvapi-local-first','nvapi-local-second']\n{CFG}\n{extra}",up.uri())).unwrap();
    cfg.validate().unwrap();
    cfg
}
fn chat() -> warp::test::RequestBuilder {
    request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({"model":"chat","stream":true}))
}
async fn dashboard(state: &AppState) -> Value {
    let r = request()
        .path("/dashboard/api")
        .header("host", "localhost")
        .remote_addr("127.0.0.1:9876".parse().unwrap())
        .reply(&build_routes(state))
        .await;
    serde_json::from_slice(r.body()).unwrap()
}
#[tokio::test]
async fn health_tracks_failover_and_tool_latency_by_target() {
    let up = MockServer::start().await;
    Mock::given(matchers::body_partial_json(json!({"model":"main"})))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({"detail":"DEGRADED"})))
        .mount(&up)
        .await;
    Mock::given(matchers::body_partial_json(json!({"model":"backup"})))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("fixtures/nvidia/tools.sse"),
            "text/event-stream",
        ))
        .mount(&up)
        .await;
    let state = AppState::new(config(&up, "[rate_limiter]\nqps_per_key=0"));
    for _ in 0..20 {
        assert_eq!(chat().reply(&build_routes(&state)).await.status(), 200);
    }
    let data = dashboard(&state).await;
    let health = &data["models"];
    assert_eq!(health["main"]["switches"]["degraded"], 20);
    assert_eq!(health["main"]["state"], "degraded");
    assert_eq!(health["backup"]["tool"]["count"], 20);
    assert_eq!(health["backup"]["text"]["count"], 0);
    assert!(health["backup"]["headers"]["p95_ms"].is_number());
    assert!(health["backup"]["last_done"].is_number());
    assert!(!data.to_string().contains("NVIDIA_OK"));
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
    cfg.model_aliases.insert("extra".into(), "main".into());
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
    let mut cfg = config(&up, "");
    cfg.model_fallbacks.clear();
    let state = AppState::new(cfg.clone());
    let mut next = config(&up, "[model_header_timeout_seconds]\nmain=1");
    next.model_fallbacks.clear();
    state.reload(next).await.unwrap();
    assert_eq!(chat().reply(&build_routes(&state)).await.status(), 504);
}
#[tokio::test]
async fn model_probe_stops_at_retry_after_and_marks_uncertainty() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[]})))
        .mount(&up)
        .await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "60"))
        .mount(&up)
        .await;
    let cfg = format!("base_url='{}'\nallow_local_base_url=true\n{CFG}", up.uri());
    let out = cli(
        &cfg,
        &[
            "--check-config",
            "--probe",
            "--model",
            "chat",
            "--checks",
            "stream,json",
            "--probe-timeout-seconds",
            "2",
            "--json",
        ],
        true,
    )
    .await;
    assert_eq!(out.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["sent_requests"], 1);
    assert_eq!(report["results"][0]["capability"], "unknown");
    assert_eq!(report["results"][1]["skipped"], "key_unavailable");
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
async fn cancelled_quota_wait_returns_the_model_slot() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"choices":[{}]})))
        .mount(&up)
        .await;
    let cfg=config(&up,"[rate_limiter]\nqps_per_key=0.001\nburst=3\ntoken_wait_ms=5000\nqps_total=0.001\nburst_total=1\n[concurrency_limit_per_model]\nmain=1");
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
async fn probe_reports_stage_when_headers_are_missing() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[]})))
        .mount(&up)
        .await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(3)))
        .mount(&up)
        .await;
    let cfg = format!("base_url='{}'\nallow_local_base_url=true\n{CFG}", up.uri());
    let out = cli(
        &cfg,
        &[
            "--check-config",
            "--probe",
            "--model",
            "main",
            "--checks",
            "stream",
            "--probe-timeout-seconds",
            "1",
            "--json",
        ],
        true,
    )
    .await;
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["results"][0]["result"], "timeout");
    assert_eq!(report["results"][0]["failure_stage"], "before_headers");
}

#[tokio::test]
async fn example_routes_qwen_fast_directly_even_with_glm_failover() {
    let glm = "z-ai/glm-5.3-flash";
    let qwen = "qwen/qwen4-35b-a3b";
    // Enable the two opt-in tables exactly as documented in the quick start.
    let tables = include_str!("../README.md")
        .split("## 启用备用模型")
        .nth(1)
        .unwrap()
        .split("```toml")
        .nth(1)
        .unwrap()
        .split("```")
        .next()
        .unwrap();
    let sample = format!("{}\n{tables}", include_str!("../config.toml.example"));
    for (alias, expected, seconds) in [
        ("qwen-fast", json!([qwen]), 0),
        ("my-chat", json!([glm, qwen]), 30),
        ("my-reasoning", json!([glm, qwen]), 180),
    ] {
        let out = cli(&sample, &["--explain-route", alias, "--json"], false).await;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["order"], expected);
        assert_eq!(report["targets"][0]["header_timeout_seconds"], seconds);
    }
    let up = MockServer::start().await;
    Mock::given(matchers::body_partial_json(json!({"model":qwen})))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(
                json!({"choices":[{"message":{"role":"assistant","content":"ok"}}]}),
            ),
        )
        .expect(1)
        .mount(&up)
        .await;
    let mut c: Config = toml::from_str(&sample).unwrap();
    c.base_url = up.uri();
    c.allow_local_base_url = true;
    c.keys = vec!["nvapi-local-first".into()];
    c.validate().unwrap();
    let state = AppState::new(c);
    let response = request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({"model":"qwen-fast","messages":[{"role":"user","content":"Hi"}]}))
        .reply(&build_routes(&state))
        .await;
    assert_eq!(response.status(), 200);
    assert_eq!(up.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn probe_effort_is_explicit_and_scoped_to_one_model() {
    let up = MockServer::start().await;
    let cfg = format!("base_url='{}'\nallow_local_base_url=true\n{CFG}", up.uri());
    let flag = "--probe-reasoning-effort";
    for args in [
        vec!["--check-config", "--model", "chat", flag, "low"],
        vec!["--check-config", "--probe", flag, "low"],
        vec![
            "--check-config",
            "--probe",
            "--model",
            "chat",
            flag,
            "invalid",
        ],
    ] {
        assert!(!cli(&cfg, &args, true).await.status.success());
    }
    assert!(up.received_requests().await.unwrap().is_empty());
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[{"id":"main"}]})))
        .mount(&up)
        .await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("fixtures/nvidia/stream.sse"),
            "text/event-stream",
        ))
        .mount(&up)
        .await;
    for effort in [Some("low"), None] {
        let mut args = vec![
            "--check-config",
            "--probe",
            "--model",
            "chat",
            "--checks",
            "stream",
            "--json",
        ];
        if let Some(value) = effort {
            args.extend([flag, value]);
        }
        let out = cli(&cfg, &args, true).await;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        let row = &report["results"][0];
        assert_eq!(row["reasoning_effort"].as_str(), effort);
        assert!(
            row["first_reasoning_ms"].as_u64().unwrap() <= row["first_text_ms"].as_u64().unwrap()
        );
        assert!(!String::from_utf8_lossy(&out.stdout).contains("hidden"));
        let body = up
            .received_requests()
            .await
            .unwrap()
            .pop()
            .unwrap()
            .body_json::<Value>()
            .unwrap();
        assert_eq!(body["model"], "main");
        assert_eq!(
            body.get("reasoning_effort").map(|v| v.as_str().unwrap()),
            effort
        );
    }
}

#[tokio::test]
async fn alias_windows_apply_to_primary_only_with_a_viable_backup() {
    let cfg = format!("{CFG}\n[alias_fallback_timeout_seconds]\nchat=1\nother=0");
    for (name, expected) in [("chat", 1), ("other", 0), ("main", 12)] {
        let out = cli(&cfg, &["--explain-route", name, "--json"], false).await;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let plan: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(plan["targets"][0]["header_timeout_seconds"], expected);
        assert_eq!(plan["targets"][1]["header_timeout_seconds"], 0);
    }
    let out = cli(
        &cfg,
        &[
            "--explain-route",
            "chat",
            "--requires",
            "tools",
            "--prompt-tokens",
            "14000",
            "--json",
        ],
        false,
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["targets"][0]
            ["header_timeout_seconds"],
        0
    );
    assert!(!cli(
        &format!("{cfg}\ntypo=4"),
        &["--explain-route", "chat"],
        false
    )
    .await
    .status
    .success());
}

#[tokio::test]
async fn slow_primary_is_skipped_temporarily_then_recovers() {
    let up = MockServer::start().await;
    let ok =
        ResponseTemplate::new(200).set_body_json(json!({"choices":[{"message":{"content":"ok"}}]}));
    Mock::given(matchers::body_partial_json(json!({"model":"main"})))
        .respond_with(ok.clone().set_delay(std::time::Duration::from_millis(1450)))
        .up_to_n_times(1)
        .mount(&up)
        .await;
    Mock::given(matchers::body_partial_json(json!({"model":"main"})))
        .respond_with(ok.clone().set_delay(std::time::Duration::from_millis(350)))
        .mount(&up)
        .await;
    Mock::given(matchers::method("POST"))
        .respond_with(ok)
        .mount(&up)
        .await;
    let state = AppState::new(config(&up, "[rate_limiter]\nqps_per_key=0"));
    let mut cfg = config(
        &up,
        r#"
[rate_limiter]
qps_per_key=0
[alias_fallback_timeout_seconds]
chat=1
[slow_model]
header_seconds=1
consecutive=1
cooldown_seconds=1
"#,
    );
    cfg.concurrency_limit_per_model.insert("main".into(), 1);
    state.reload(cfg).await.unwrap();
    let routes = build_routes(&state);
    for _ in 0..2 {
        let r = chat().reply(&routes).await;
        assert_eq!(r.headers()["x-proxy-model"], "backup");
    }
    assert_eq!(up.received_requests().await.unwrap().len(), 3);
    let health = &dashboard(&state).await["models"]["main"];
    assert_eq!(health["switches"]["slow_model"], 1);
    assert!(health["slow_remaining_seconds"].as_u64().unwrap() > 0);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    // Only the trial request may queue for the primary while it recovers.
    let (trial, parallel) = tokio::join!(biased; chat().reply(&routes),chat().reply(&routes));
    assert_eq!(trial.headers()["x-proxy-model"], "main");
    assert_eq!(parallel.headers()["x-proxy-model"], "backup");
    let health = &dashboard(&state).await["models"]["main"];
    assert_eq!(health["slow_remaining_seconds"], 0);
    assert!(health["trend"]
        .as_array()
        .unwrap()
        .iter()
        .any(|b| b["headers_ms"].is_number()));
}

#[tokio::test]
async fn schedule_is_opt_in_and_checks_only_configured_targets() {
    let up = MockServer::start().await;
    let cfg=format!("base_url='{}'\nallow_local_base_url=true\n{CFG}\n[scheduled_probe]\ninterval_seconds=300\nmodels=['main']",up.uri());
    assert!(cli(&cfg, &["--validate"], true).await.status.success());
    for invalid in [
        cfg.replace("300", "1"),
        cfg.replace("['main']", "['typo']"),
        cfg.replace("['main']", "[]"),
        cfg.replace("['main']", "['main','main']"),
    ] {
        assert!(!cli(&invalid, &["--validate"], true).await.status.success());
    }
    assert!(up.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn scheduled_streams_are_serial_redacted_and_stop_on_reload() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("fixtures/nvidia/stream.sse"),
            "text/event-stream",
        ))
        .mount(&up)
        .await;
    let on = config(
        &up,
        "[scheduled_probe]\ninterval_seconds=60\nmodels=['main','backup']",
    );
    let state = AppState::new(on);
    let task = tokio::spawn(state.clone().scheduled_probes());
    for (index, model) in ["main", "backup"].iter().enumerate() {
        tokio::task::yield_now().await;
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(61)).await;
        tokio::time::resume();
        let mut data = dashboard(&state).await;
        for _ in 0..50 {
            if data["models"][model]["probe"]["result"] == "ok" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            data = dashboard(&state).await;
        }
        let row = &data["models"][model];
        assert_eq!(row["probe"]["result"], "ok");
        assert!(row["probe"]["first_text_ms"].is_number());
        assert_eq!(row["attempts"], 0);
        assert!(!data.to_string().contains("hidden"));
        assert!(!data.to_string().contains("nvapi-"));
        let calls = up.received_requests().await.unwrap();
        assert_eq!(calls.len(), index + 1);
        assert_eq!(calls[index].body_json::<Value>().unwrap()["model"], *model);
    }
    state.reload(config(&up, "")).await.unwrap();
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(65)).await;
    tokio::time::resume();
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    assert_eq!(up.received_requests().await.unwrap().len(), 2);
    assert!(dashboard(&state).await["models"]["main"]["probe"].is_null());
    task.abort();
}

#[tokio::test]
async fn slow_disconnect_uses_backup_instead_of_repeating_the_long_wait() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut cfg: Config=toml::from_str(&format!("base_url='http://{addr}'\nallow_local_base_url=true\nkeys=['nvapi-local-only']\n{CFG}\n[slow_model]\nheader_seconds=1\nconsecutive=1\ncooldown_seconds=60")).unwrap();
    cfg.retry.backoff_base_ms = 0;
    let state = AppState::new(cfg);
    let server = tokio::spawn(async move {
        for i in 0..2 {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut buf = [0; 4096];
            let mut used = 0;
            loop {
                let n = conn.read(&mut buf[used..]).await.unwrap();
                assert!(n > 0);
                used += n;
                if buf[..used].ends_with(b"}") {
                    break;
                }
            }
            if i == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(1050)).await;
            } else {
                conn.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                )
                .await
                .unwrap();
            }
        }
    });
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        chat().reply(&build_routes(&state)),
    )
    .await
    .unwrap();
    server.await.unwrap();
    assert_eq!(response.headers()["x-proxy-model"], "backup");
    assert_eq!(
        dashboard(&state).await["models"]["main"]["switches"]["slow_disconnect"],
        1
    );
}
