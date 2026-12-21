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

#[tokio::test]
async fn stalled_large_nonstream_releases_slot() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut c = cfg(&format!("http://{}", listener.local_addr().unwrap()));
    c.timeout.request_seconds = 1;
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
