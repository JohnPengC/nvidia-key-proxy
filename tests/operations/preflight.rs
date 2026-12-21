//! Release review regressions run against loopback only.
use super::*;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn accept_chat(listener: tokio::net::TcpListener) -> tokio::net::TcpStream {
    let (mut conn, _) = listener.accept().await.unwrap();
    let mut data = vec![0; 4096];
    let mut used = 0;
    while !data[..used].ends_with(b"}") {
        let n = conn.read(&mut data[used..]).await.unwrap();
        assert_ne!(n, 0);
        used += n;
    }
    conn
}

#[tokio::test]
async fn independent_output_cap() {
    let up = upstream(410).await;
    let mut c = cfg(&up.uri());
    c.empty_shell_pre_clamp_max_tokens.insert("main".into(), 64);
    c.empty_shell_pre_clamp_max_tokens
        .insert("backup".into(), 256);
    let state = AppState::new(c);
    let routes = build_routes(&state);
    for _ in 0..2 {
        assert_eq!(
            chat()
                .path("/v1/chat/completions?mode=demo")
                .reply(&routes)
                .await
                .status(),
            200
        );
    }
    let observed: Vec<_> = up
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|r| {
            assert_eq!(r.url.query(), Some("mode=demo"));
            r.body_json::<Value>().unwrap()["max_tokens"]
                .as_u64()
                .unwrap()
        })
        .collect();
    assert_eq!(observed, vec![64, 256, 256]);
}

#[tokio::test]
async fn key_reload_while_waiting() {
    let up = upstream(200).await;
    let mut c = cfg(&up.uri());
    c.rate_limiter.qps_per_key = 0.1;
    c.rate_limiter.burst = 1;
    c.rate_limiter.token_wait_ms = 2000;
    let state = AppState::new(c.clone());
    let routes = build_routes(&state);
    assert_eq!(chat().reply(&routes).await.status(), 200);
    let second = chat().reply(&routes);
    tokio::pin!(second);
    assert!(futures_util::poll!(&mut second).is_pending());
    assert_eq!(up.received_requests().await.unwrap().len(), 1);
    assert_eq!(state.key_pool.snapshot().await[0]["in_flight"], 1);
    c.keys = vec!["nvapi-local-replacement".into()];
    state.reload(c).await.unwrap();
    let status = tokio::time::timeout(Duration::from_secs(1), second)
        .await
        .unwrap()
        .status();
    let calls = up.received_requests().await.unwrap();
    assert_eq!(status, 200);
    assert_eq!(calls.len(), 2);
    assert_ne!(
        calls[1].headers["authorization"],
        calls[0].headers["authorization"]
    );
    assert_eq!(state.key_pool.snapshot().await[0]["in_flight"], 0);
}

#[tokio::test]
async fn truncated_429_preserves_cooldown() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let state = AppState::new(cfg(&format!("http://{}", listener.local_addr().unwrap())));
    let server = tokio::spawn(async move {
        let mut conn = accept_chat(listener).await;
        conn.write_all(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 120\r\nContent-Length: 70\r\nConnection: close\r\n\r\n{").await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    });
    let r = chat().reply(&build_routes(&state)).await;
    server.await.unwrap();
    let counts = state.key_pool.count_states().await;
    assert_eq!(r.status(), 429);
    assert_eq!(r.headers()["retry-after"], "120");
    assert_eq!(counts.1, 1);
    let next = chat().reply(&build_routes(&state)).await;
    assert_eq!(next.status(), 503);
    assert!(
        next.headers()["retry-after"]
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            >= 119
    );
}

#[tokio::test]
async fn retired_only_backup_does_not_replace_a_good_primary() {
    let up = MockServer::start().await;
    Mock::given(matchers::body_partial_json(json!({"model":"main"})))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(1300))
                .set_body_json(json!({"choices":[{"message":{"content":"ok"}}]})),
        )
        .mount(&up)
        .await;
    Mock::given(matchers::body_partial_json(json!({"model":"backup"})))
        .respond_with(
            ResponseTemplate::new(410).set_body_json(json!({"error":{"message":"retired"}})),
        )
        .mount(&up)
        .await;
    let mut c = cfg(&up.uri());
    c.model_fallbacks
        .insert("main".into(), vec!["backup".into()]);
    c.model_fallback_timeout_seconds = 1;
    c.concurrency_limit_per_model.insert("main".into(), 1);
    let state = AppState::new(c);
    let routes = build_routes(&state);
    // 第一条请求占用并发名额，第二条请求已完成初次选择，仍在排队。
    let mut first = Box::pin(chat().reply(&routes));
    assert!(futures_util::poll!(&mut first).is_pending());
    let mut queued = Box::pin(chat().reply(&routes));
    assert!(futures_util::poll!(&mut queued).is_pending());
    assert_eq!(state.key_pool.snapshot().await[0]["in_flight"], 1);
    let gone = request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({"model":"backup","messages":[]}))
        .reply(&routes)
        .await;
    assert_eq!(gone.status(), 410);
    drop(first);
    for r in [queued.await, chat().reply(&routes).await] {
        assert_eq!(r.status(), 200);
        assert_eq!(r.headers()["x-proxy-model"], "main");
        assert_eq!(r.headers()["x-proxy-failover"], "0");
    }
    let calls = up.received_requests().await.unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|r| r.body_json::<Value>().unwrap()["model"] == "backup")
            .count(),
        1
    );
}

#[tokio::test]
async fn proxy_preserves_query() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[]})))
        .mount(&up)
        .await;
    let state = AppState::new(cfg(&up.uri()));
    let r = request()
        .path("/v1/files?limit=1&order=asc&tag=a%2Fb&tag=b+c&empty=")
        .reply(&build_routes(&state))
        .await;
    assert_eq!(r.status(), 200);
    assert_eq!(
        up.received_requests().await.unwrap()[0].url.query(),
        Some("limit=1&order=asc&tag=a%2Fb&tag=b+c&empty=")
    );
}

#[tokio::test]
async fn sse_chinese_split_across_three_reads() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let state = AppState::new(cfg(&format!("http://{}", listener.local_addr().unwrap())));
    let full =
        "data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\n\ndata: [DONE]\n\n".as_bytes();
    let offset = std::str::from_utf8(full).unwrap().find('你').unwrap();
    let server = tokio::spawn(async move {
        let mut conn = accept_chat(listener).await;
        conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await.unwrap();
        for chunk in [
            &full[..offset + 1],
            &full[offset + 1..offset + 2],
            &full[offset + 2..],
        ] {
            conn.write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
                .await
                .unwrap();
            conn.write_all(chunk).await.unwrap();
            conn.write_all(b"\r\n").await.unwrap();
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        conn.write_all(b"0\r\n\r\n").await.unwrap();
    });
    let r = request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({"model":"chat","stream":true,"messages":[]}))
        .reply(&build_routes(&state))
        .await;
    server.await.unwrap();
    assert_eq!(r.body().as_ref(), full);
}

async fn probe_command(up: &MockServer) -> (bool, Value) {
    let path = std::env::temp_dir().join(format!("dummy-probe-{}.toml", fastrand::u64(..)));
    std::fs::write(
        &path,
        format!(
            "base_url='{}'\nallow_local_base_url=true\n[model_aliases]\nchat='main'\n",
            up.uri()
        ),
    )
    .unwrap();
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_nvidia-key-proxy"))
        .env_clear()
        .env("NVIDIA_CONFIG_PATH", &path)
        .env("NVIDIA_KEYS", "nvapi-local-only")
        .args([
            "--check-config",
            "--probe",
            "--checks",
            "text,stream",
            "--json",
        ])
        .output()
        .await
        .unwrap();
    std::fs::remove_file(path).unwrap();
    let r = serde_json::from_slice(&out.stdout).unwrap();
    (out.status.success(), r)
}

#[tokio::test]
async fn incomplete_probe_cannot_pass() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[{"id":"main"}]})))
        .mount(&up)
        .await;
    Mock::given(matchers::method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Retry-After", "60")
                .set_body_json(json!({"choices":[{"message":{"content":"ok"}}]})),
        )
        .mount(&up)
        .await;
    let (success, r) = probe_command(&up).await;
    assert!(!success && r["ok"] == false);
    assert_eq!(r["complete"], false);
    assert_eq!(r["results"][1]["skipped"], "key_unavailable");
    assert_eq!(r["sent_requests"], 1);
}

#[tokio::test]
async fn catalog_retry_after_before_inference() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "60"))
        .mount(&up)
        .await;
    Mock::given(matchers::method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"choices":[{"message":{"content":"ok"}}]})),
        )
        .mount(&up)
        .await;
    let (success, r) = probe_command(&up).await;
    assert!(!success);
    assert_eq!(r["results"][0]["skipped"], "catalog_rate_limited");
    assert_eq!(up.received_requests().await.unwrap().len(), 1);
    assert_eq!(r["sent_requests"], 0);
}

#[tokio::test]
async fn stalled_large_nonstream_releases_slot() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut c = cfg(&format!("http://{}", listener.local_addr().unwrap()));
    c.request_timeout_seconds = 1;
    c.concurrency_limit_per_model.insert("main".into(), 1);
    c.concurrency_queue_timeout_ms = 100;
    let state = AppState::new(c);
    let routes = build_routes(&state);
    let server = tokio::spawn(async move {
        let mut conn = accept_chat(listener).await;
        conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 90000\r\nConnection: close\r\n\r\n{\"choices\":[{\"message\":{\"content\":\"").await.unwrap();
        conn.write_all(&vec![b'x'; 70 * 1024]).await.unwrap();
        tokio::time::sleep(Duration::from_secs(4)).await;
    });
    // warp::test::reply panics on stream errors. Observe the real HTTP client instead.
    let downstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = downstream.local_addr().unwrap();
    let proxy = tokio::spawn(warp::serve(routes).incoming(downstream).run());
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/v1/chat/completions"))
        .json(&json!({"model":"chat","messages":[]}))
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let error = response.bytes().await.unwrap_err();
    assert!(
        !error.is_timeout(),
        "proxy should close the body before client timeout"
    );
    assert_eq!(state.key_pool.snapshot().await[0]["in_flight"], 0);
    proxy.abort();
    server.abort();
}

#[tokio::test]
async fn skip_open_backup_and_keep_next_eligible_target() {
    let up = MockServer::start().await;
    for (name, code) in [("main", 410), ("backup", 504), ("third", 200)] {
        Mock::given(matchers::body_partial_json(json!({"model":name})))
            .respond_with(ResponseTemplate::new(code).set_body_json(json!({"model":name})))
            .mount(&up)
            .await;
    }
    let mut c = cfg(&up.uri());
    c.circuit_breaker_threshold = 1;
    let state = AppState::new(c);
    let routes = build_routes(&state);
    let warmup = request()
        .method("POST")
        .path("/v1/chat/completions")
        .json(&json!({"model":"backup","messages":[]}))
        .reply(&routes)
        .await;
    assert_eq!(warmup.status(), 504);
    let r = chat().reply(&routes).await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-proxy-model"], "third");
    assert_eq!(r.headers()["x-proxy-failover"], "1");
    assert_eq!(up.received_requests().await.unwrap().len(), 3);
}

#[tokio::test]
async fn catalog_wait_on_success_also_pauses_probes() {
    let up = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("retry-after", "30")
                .set_body_json(json!({"data":[{"id":"main"}]})),
        )
        .mount(&up)
        .await;
    let (success, report) = probe_command(&up).await;
    assert!(!success);
    assert_eq!(report["catalog_models"], 1);
    assert_eq!(report["sent_requests"], 0);
    assert_eq!(report["complete"], false);
    assert_eq!(report["results"][1]["skipped"], "catalog_retry_after");
    assert_eq!(up.received_requests().await.unwrap().len(), 1);
}
