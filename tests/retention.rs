//! Separate test process for process-wide Prometheus registrations.
use nvidia_key_proxy::{build_routes, AppState, Config};
use serde_json::json;
use warp::test::request;

#[tokio::test]
async fn reloads_share_one_model_label_budget() {
    let mut cfg: Config =
        toml::from_str("keys=['nvapi-local-operations']\nrequest_max_prompt_tokens=1").unwrap();
    let state = AppState::new(cfg.clone());
    let routes = build_routes(&state);
    for i in 0..100 {
        for name in ["a", "b", "c"] {
            cfg.model_aliases
                .insert(name.into(), format!("target-{name}-{i}"));
        }
        cfg.validate().unwrap();
        state.reload(cfg.clone()).await.unwrap();
        for name in ["a", "b", "c"] {
            let r = request()
                .method("POST")
                .path("/v1/chat/completions")
                .json(
                    &json!({"model":name,"messages":[{"role":"user","content":"over the limit"}]}),
                )
                .reply(&routes)
                .await;
            assert_eq!(r.status(), 413);
        }
    }
    let metrics = state.metrics.render();
    let labels = metrics
        .lines()
        .filter(|line| line.starts_with("proxy_prompt_rejected_total{"))
        .collect::<Vec<_>>();
    assert_eq!(labels.len(), 257);
    assert!(labels.iter().any(|l| l.contains("target-a-0")));
    assert!(labels
        .iter()
        .any(|l| l.contains("_unknown") && l.ends_with(" 44")));
}
