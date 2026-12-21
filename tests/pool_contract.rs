use nvidia_key_proxy::{build_routes, AppState, Config};
use serde_json::json;
use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

fn config(server: &MockServer, extra: &str) -> Config {
    toml::from_str(&format!(
        r#"keys=["nvapi-local-first","nvapi-local-second"]
base_url="{}"
allow_local_base_url=true
{extra}"#,
        server.uri()
    ))
    .unwrap()
}
fn chat() -> warp::test::RequestBuilder {
    warp::test::request().method("POST").path("/v1/chat/completions").json(&json!({"model":"exact/model","stream":true,"max_tokens":32768,"messages":[{"role":"user","content":"你好"}]}))
}
#[tokio::test]
async fn independent_keys_retry_once_without_rewriting_the_request() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "65"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"choices":[{"message":{"content":"ok"}}]})),
        )
        .mount(&server)
        .await;
    let state = AppState::new(config(&server, ""));
    let reply = chat().reply(&build_routes(&state)).await;
    assert_eq!(reply.status(), 200);
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 2);
    assert_ne!(
        calls[0].headers["authorization"],
        calls[1].headers["authorization"]
    );
    assert_eq!(calls[0].body, calls[1].body);
    assert_eq!(
        calls[1].body_json::<serde_json::Value>().unwrap()["model"],
        "exact/model"
    );
    assert_eq!(state.key_pool.count_states().await.1, 1);
}

#[tokio::test]
async fn shared_group_cools_together_and_preserves_the_original_error() {
    let up = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "120")
                .set_body_json(json!({"error":{"message":"limited"}})),
        )
        .expect(1)
        .mount(&up)
        .await;
    let cfg = config(
        &up,
        "[rate_limiter.groups.team]\nkey_indices=[1,2]\nqps=1\nburst=4",
    );
    let state = AppState::new(cfg);
    let r = chat().reply(&build_routes(&state)).await;
    assert_eq!(r.status(), 429);
    assert_eq!(r.headers()["retry-after"], "120");
    assert!(String::from_utf8_lossy(r.body()).contains("limited"));
    assert_eq!(state.key_pool.count_states().await.1, 2);
}
#[tokio::test]
async fn no_rotation_on_model_or_request_errors() {
    for code in [400, 403, 404, 410, 422, 503, 504] {
        let up = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(code))
            .expect(1)
            .mount(&up)
            .await;
        let state = AppState::new(config(&up, ""));
        assert_eq!(chat().reply(&build_routes(&state)).await.status(), code);
    }
}
#[tokio::test]
async fn stream_preamble_does_not_commit_or_extend_deadline() {
    use warp::{Filter, Reply};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream=warp::any().map(||{
let body=warp::reply::stream(futures_util::stream::unfold((),|()|async{
tokio::time::sleep(std::time::Duration::from_millis(40)).await;
Some((Ok::<_,std::io::Error>(bytes::Bytes::from_static(b": ping\n\ndata: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n")),()))
})).into_response().into_body();
warp::http::Response::builder().header("content-type","text/event-stream").body(body).unwrap()
});
    let service = tokio::spawn(warp::serve(upstream).incoming(listener).run());
    let cfg:Config=toml::from_str(&format!("keys=['nvapi-local-secret']\nbase_url='http://{addr}'\nallow_local_base_url=true\n[timeout]\nfirst_content_seconds=1")).unwrap();
    let state = AppState::new(cfg);
    let routes = build_routes(&state);
    let dashboard = || async {
        let r = warp::test::request()
            .header("host", "localhost")
            .remote_addr("127.0.0.1:12345".parse().unwrap())
            .path("/dashboard/api")
            .reply(&routes)
            .await;
        serde_json::from_slice::<serde_json::Value>(r.body()).unwrap()
    };
    let response = chat().reply(&routes);
    tokio::pin!(response);
    tokio::select! { _=&mut response=>panic!("committed before content"),_=tokio::time::sleep(std::time::Duration::from_millis(300))=>{}}
    let state = dashboard().await;
    assert_eq!(state["ongoing"][0]["stage"], "first_content");
    assert!(!state.to_string().contains("nvapi-local-secret"));
    let r = tokio::time::timeout(std::time::Duration::from_secs(2), response)
        .await
        .unwrap();
    assert_eq!(r.status(), 504);
    assert!(String::from_utf8_lossy(r.body()).contains("first_content_timeout"));
    let state = dashboard().await;
    assert_eq!(state["pool"][0]["attempts"], 1);
    assert_eq!(state["keys"]["in_flight"], 0);
    assert_eq!(state["ongoing"], json!([]));
    service.abort();
}
#[tokio::test]
async fn tool_or_reasoning_begins_stream_without_plain_text() {
    for delta in [
        json!({"tool_calls":[{"index":0,"function":{"name":"clock"}}]}),
        json!({"reasoning_content":"thinking"}),
    ] {
        let up = MockServer::start().await;
        let data = format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"delta":delta}]})
        );
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200).set_body_raw(data.clone(), "text/event-stream"),
            )
            .mount(&up)
            .await;
        let state = AppState::new(config(&up, ""));
        let r = chat().reply(&build_routes(&state)).await;
        assert_eq!(r.status(), 200);
        assert_eq!(r.body().as_ref(), data.as_bytes());
    }
}

#[tokio::test]
async fn key_reload_cannot_reset_shared_retry_after() {
    let up = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "120"))
        .expect(1)
        .mount(&up)
        .await;
    let mut cfg=config(&up,"[rate_limiter]\ntoken_wait_ms=0\n[rate_limiter.groups.shared]\nkey_indices=[1,2]\nqps=10\nburst=20");
    let state = AppState::new(cfg.clone());
    let routes = build_routes(&state);
    assert_eq!(chat().reply(&routes).await.status(), 429);
    cfg.keys[0] = "nvapi-replaced-key".into();
    state.reload(cfg).await.unwrap();
    let r = chat().reply(&routes).await;
    assert_eq!(r.status(), 429);
    assert!(
        r.headers()["retry-after"]
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            >= 119
    );
}
#[tokio::test]
async fn auth_error_does_not_reuse_the_same_key() {
    let up = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&up)
        .await;
    let mut cfg = config(&up, "");
    cfg.keys.truncate(1);
    let state = AppState::new(cfg);
    assert_eq!(chat().reply(&build_routes(&state)).await.status(), 401);
}
#[tokio::test]
async fn no_replay_for_unrelated_post() {
    let up = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429))
        .expect(1)
        .mount(&up)
        .await;
    let state = AppState::new(config(&up, ""));
    let r = chat().path("/v1/files").reply(&build_routes(&state)).await;
    assert_eq!(r.status(), 429);
}
#[tokio::test]
async fn replacement_does_not_extend_request_deadline() {
    let up = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429).set_delay(std::time::Duration::from_millis(600)))
        .up_to_n_times(1)
        .mount(&up)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(std::time::Duration::from_millis(700)))
        .mount(&up)
        .await;
    let state = AppState::new(config(&up, "[timeout]\nrequest_seconds=1"));
    let r = chat().reply(&build_routes(&state)).await;
    assert_eq!(r.status(), 504);
    assert_eq!(up.received_requests().await.unwrap().len(), 2);
    assert!(state
        .key_pool
        .snapshot()
        .await
        .iter()
        .all(|k| k["in_flight"] == 0));
}

#[tokio::test]
async fn dashboard_counts_upstream_attempts_separately_from_stream_usage() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    let stream = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":7}}\n\ndata: [DONE]\n\n";
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(stream, "text/event-stream"))
        .mount(&server)
        .await;
    let state = AppState::new(config(&server, ""));
    let routes = build_routes(&state);
    assert_eq!(chat().reply(&routes).await.status(), 200);
    let reply = warp::test::request()
        .path("/dashboard/api")
        .header("host", "localhost")
        .remote_addr("127.0.0.1:1234".parse().unwrap())
        .reply(&routes)
        .await;
    assert_eq!(reply.status(), 200);
    let data: serde_json::Value = serde_json::from_slice(reply.body()).unwrap();
    let stats = &data["stats"];
    assert_eq!(stats["requests"], 1);
    assert_eq!(stats["retries"], 1);
    assert_eq!(stats["events"]["rate_limited"], 1);
    assert_eq!(stats["sse"]["completed"], 1);
    assert_eq!(stats["input_tokens"], 12);
    assert_eq!(stats["output_tokens"], 7);
    assert_eq!(stats["tokens"], 19);
}

#[tokio::test]
async fn default_retry_only_switches_keys_for_auth_or_quota() {
    for status in [
        500, 502, 503, 504, 529, 400, 403, 404, 408, 410, 422, 401, 429,
    ] {
        let up = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status))
            .mount(&up)
            .await;
        let state = AppState::new(config(&up, ""));
        let response = chat().reply(&build_routes(&state)).await;
        assert_eq!(response.status(), status);
        let calls = up.received_requests().await.unwrap();
        let expected = if matches!(status, 401 | 429) { 2 } else { 1 };
        assert_eq!(calls.len(), expected, "status {status}");
        if expected == 2 {
            assert_ne!(
                calls[0].headers["authorization"],
                calls[1].headers["authorization"]
            );
        }
    }
}

#[tokio::test]
async fn early_disconnect_does_not_replay_an_accepted_post() {
    use tokio::io::AsyncReadExt;
    for enabled in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cfg:Config=toml::from_str(&format!("keys=['nvapi-test']\nbase_url='http://{addr}'\nallow_local_base_url=true\n[retry]\nretry_transient={enabled}")).unwrap();
        let state = AppState::new(cfg);
        let routes = build_routes(&state);
        let server = tokio::spawn(async move {
            let mut calls = 0;
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = [0; 4096];
                if socket.read(&mut buf).await.unwrap() > 0 {
                    calls += 1;
                }
                drop(socket);
                if calls == 2 {
                    break;
                }
            }
        });
        let response = chat().reply(&routes).await;
        assert_eq!(response.status(), 502);
        let dashboard = warp::test::request()
            .path("/dashboard/api")
            .header("host", "localhost")
            .remote_addr("127.0.0.1:1234".parse().unwrap())
            .reply(&routes)
            .await;
        let data: serde_json::Value = serde_json::from_slice(dashboard.body()).unwrap();
        assert_eq!(data["stats"]["retries"], 0);
        assert_eq!(data["stats"]["events"]["eof"], 1);
        server.abort();
    }
}

#[tokio::test]
async fn transient_opt_in_respects_total_budget_and_wait_hint() {
    for (budget, wait, calls) in [(0, false, 1), (2, true, 1), (2, false, 2)] {
        let up = MockServer::start().await;
        let mut response = ResponseTemplate::new(502);
        if wait {
            response = response.insert_header("Retry-After", "10");
        }
        Mock::given(method("POST"))
            .respond_with(response)
            .mount(&up)
            .await;
        let state = AppState::new(config(
            &up,
            &format!("[retry]\nretry_transient=true\nmax_retries={budget}"),
        ));
        assert_eq!(chat().reply(&build_routes(&state)).await.status(), 502);
        assert_eq!(up.received_requests().await.unwrap().len(), calls);
    }
}
