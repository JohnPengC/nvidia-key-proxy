use nvidia_key_proxy::{build_routes, AppState, Config};
use serde_json::json;
use warp::test::request;

#[tokio::test]
async fn reloads_share_one_model_label_budget() {
    let mut cfg: Config =
        toml::from_str("keys=['nvapi-local-operations']\nallow_local_base_url=true").unwrap();
    let up = wiremock::MockServer::start().await;
    cfg.base_url = up.uri();
    cfg.rate_limiter.qps_per_key = 0.;
    let state = AppState::new(cfg.clone());
    let routes = build_routes(&state);
    for i in 0..100 {
        cfg.timeout.request_seconds = 30 + i;
        cfg.validate().unwrap();
        state.reload(cfg.clone()).await.unwrap();
        for name in ["a", "b", "c"] {
            let r = request()
                .method("POST")
                .path("/v1/chat/completions")
                .json(
                    &json!({"model":format!("target-{name}-{i}"),"messages":[{"role":"user","content":"over the limit"}]}),
                )
                .reply(&routes)
                .await;
            assert_eq!(r.status(), 404);
        }
    }
    let resp = request()
        .path("/dashboard/api")
        .header("host", "localhost")
        .remote_addr("127.0.0.1:1234".parse().unwrap())
        .reply(&routes)
        .await;
    let data: serde_json::Value = serde_json::from_slice(resp.body()).unwrap();
    let models = data["models"].as_object().unwrap();
    assert_eq!(models.len(), 256);
    assert!(models.contains_key("target-a-0"));
    assert_eq!(data["stats"]["requests"], 300);
    assert_eq!(data["stats"]["events"]["applied"], 100);
}
