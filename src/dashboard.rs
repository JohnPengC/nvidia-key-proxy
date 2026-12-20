//! 内置只读面板。静态资源不携带运行数据，数据端点单独鉴权。
use crate::{check_admin_token, metrics, AdminDisabled, AppState};
use serde_json::json;
use warp::{http::HeaderMap, Filter, Rejection, Reply};

use std::net::SocketAddr;
use std::sync::Arc;

pub(crate) fn routes(
    state: &AppState,
) -> impl Filter<Extract = (impl Reply,), Error = Rejection> + Clone {
    let state = Arc::new(state.clone());
    warp::path("dashboard")
        .and(warp::get())
        .and(warp::path::tail())
        .and(warp::header::headers_cloned())
        .and(warp::addr::remote())
        .and_then(move |tail, headers, peer| serve(state.clone(), tail, headers, peer))
}

fn authorize(
    state: &AppState,
    headers: &HeaderMap,
    peer: Option<SocketAddr>,
) -> Result<(), Rejection> {
    let auth = &state.config.auth;
    if !auth.admin_token.is_empty() {
        return check_admin_token(&auth.admin_token, headers);
    }
    if auth.enabled {
        return check_admin_token(&auth.bearer_token, headers);
    }
    let host = headers
        .get("host")
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.parse::<warp::http::uri::Authority>().ok());
    let local = host.is_some_and(|h| matches!(h.host(), "127.0.0.1" | "localhost" | "[::1]"));
    if local
        && peer.is_some_and(|p| p.ip().is_loopback())
        && state
            .config
            .listen_addr
            .parse::<SocketAddr>()
            .is_ok_and(|a| a.ip().is_loopback())
    {
        Ok(())
    } else {
        Err(warp::reject::custom(AdminDisabled))
    }
}

async fn serve(
    state: Arc<AppState>,
    tail: warp::path::Tail,
    headers: HeaderMap,
    peer: Option<SocketAddr>,
) -> Result<impl Reply, Rejection> {
    let (mime, data) = match tail.as_str() {
        "" => (
            "text/html; charset=utf-8",
            bytes::Bytes::from(include_str!("dashboard/index.html")),
        ),
        "app.css" => (
            "text/css; charset=utf-8",
            bytes::Bytes::from(include_str!("dashboard/app.css")),
        ),
        "app.js" => (
            "text/javascript; charset=utf-8",
            bytes::Bytes::from(include_str!("dashboard/app.js")),
        ),
        "logo.svg" => (
            "image/svg+xml",
            bytes::Bytes::from(include_str!("dashboard/logo.svg")),
        ),
        "api" => {
            authorize(&state, &headers, peer)?;
            (
                "application/json",
                bytes::Bytes::from(snapshot(&state).await.to_string()),
            )
        }
        _ => return Err(warp::reject::not_found()),
    };
    Ok(warp::http::Response::builder()
        .header("content-type", mime)
        .header("cache-control", "no-store")
        .header("x-content-type-options", "nosniff")
        .header(
            "content-security-policy",
            concat!(
                "default-src 'self'; object-src 'none'; ",
                "base-uri 'none'; frame-ancestors 'none'; form-action 'none'"
            ),
        )
        .body(data)
        .expect("static dashboard headers"))
}

async fn snapshot(state: &AppState) -> serde_json::Value {
    let current = state.runtime.current.read().await;
    let cfg = &current.config;
    let mut routes = vec![];
    let mut aliases: std::collections::BTreeMap<&str, Vec<&str>> = Default::default();
    for (name, target) in &cfg.model_aliases {
        aliases.entry(target).or_default().push(name);
    }
    for primary in cfg.model_fallbacks.keys() {
        aliases.entry(primary).or_default();
    }
    let limits = cfg.model_limits().unwrap_or_default();
    for (target, mut names) in aliases {
        names.sort_unstable();
        let remaining = current.proxy.retirement_remaining(target).await;
        let overrides: std::collections::BTreeMap<_, _> = names
            .iter()
            .filter_map(|&name| {
                cfg.alias_fallback_timeout_seconds
                    .get(name)
                    .map(|s| (name, s))
            })
            .collect();
        routes.push(json!({
            "alias_timeouts":overrides,
            "model":target,"aliases":names,"fallbacks":cfg.model_fallbacks.get(target).map(Vec::as_slice).unwrap_or_default(),
            "retired_seconds":remaining,"limit":limits.get(target).copied().unwrap_or_default(),
        }));
    }
    let mut models = std::collections::BTreeMap::new();
    for model in cfg
        .model_aliases
        .values()
        .chain(cfg.model_fallbacks.keys())
        .chain(cfg.model_fallbacks.values().flatten())
        .chain(cfg.model_header_timeout_seconds.keys())
        .chain(cfg.model_capabilities.keys())
    {
        if models.contains_key(model) {
            continue;
        }
        let mut health = state.metrics.models.summary(model);
        let retired = current.proxy.retirement_remaining(model).await;
        if retired > 0 {
            health["state"] = json!("retired");
        }
        health["slow_remaining_seconds"] = json!(current.proxy.slow_remaining(model));
        health["retired_seconds"] = json!(retired);
        health["header_timeout_seconds"] = json!(cfg.model_header_timeout_seconds.get(model));
        if let Some(schedule) = &cfg.scheduled_probe {
            if schedule.models.contains(model) {
                health["probe_interval_seconds"] = json!(schedule.interval_seconds);
                health["probe"] = state
                    .runtime
                    .probes
                    .read()
                    .await
                    .get(model)
                    .cloned()
                    .unwrap_or_default();
            }
        }
        models.insert(model, health);
    }
    let (active, cooling, disabled, expired) = state.key_pool.count_states().await;
    json!({
        "ready":state.health_checker.is_ready() && active>0,
        "keys":{"active":active,"cooling":cooling,"disabled":disabled,"expired":expired,"in_flight":state.key_pool.in_flight_total().await},
        "config":{"version":current.version,"status":current.status,"changed":current.changed},
        "models":models,"routes":routes,"stats":metrics::overview(),"history":&*state.runtime.history.read().await,
    })
}
