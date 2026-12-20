//! 无监听的模型体检。目录只用于发现，不能证明推理可用。
use crate::Config;
use reqwest::StatusCode;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

pub fn classify(status: StatusCode, body: &[u8]) -> &'static str {
    match status {
        StatusCode::GONE => "retired",
        StatusCode::NOT_FOUND => "not_found_for_key",
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => "unauthorized",
        StatusCode::TOO_MANY_REQUESTS => "rate_limited",
        StatusCode::BAD_REQUEST if String::from_utf8_lossy(body).contains("DEGRADED") => "degraded",
        _ if status.is_success() => {
            let value = serde_json::from_slice::<Value>(body).unwrap_or_default();
            if value["choices"][0]["message"]["content"]
                .as_str()
                .is_some_and(|s| !s.trim().is_empty())
            {
                "ok"
            } else {
                "no_text"
            }
        }
        _ => "upstream_error",
    }
}

pub async fn check(config: &Config, probe: bool) -> bool {
    let client = reqwest::Client::new();
    let base = config.base_url.trim_end_matches('/');
    let catalog = async {
        let response = client
            .get(format!("{base}/v1/models"))
            .timeout(Duration::from_secs(config.health_check.timeout_seconds))
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?;
        let value = response.json::<Value>().await.ok()?;
        Some(
            value
                .get("data")?
                .as_array()?
                .iter()
                .filter_map(|v| v["id"].as_str().map(String::from))
                .collect::<HashSet<_>>(),
        )
    }
    .await;
    match &catalog {
        Some(ids) => println!("catalog models={}", ids.len()),
        None => eprintln!("catalog unavailable"),
    }
    let mut targets = BTreeMap::<_, Vec<_>>::new();
    for (alias, target) in &config.model_aliases {
        targets.entry(target).or_default().push(alias.as_str());
    }
    for (primary, backups) in &config.model_fallbacks {
        targets.entry(primary).or_insert_with(|| vec!["primary"]);
        for backup in backups {
            targets.entry(backup).or_default().push("fallback");
        }
    }
    let mut ok = catalog.is_some();
    for (target, mut aliases) in targets {
        aliases.sort_unstable();
        let listed = match &catalog {
            None => "unknown",
            Some(ids) if ids.contains(target) => "listed",
            _ => "missing",
        };
        let result = if probe {
            let response = client
                .post(format!("{base}/v1/chat/completions"))
                .bearer_auth(&config.keys[0])
                .timeout(Duration::from_secs(120))
                .json(&json!({
                    "model": target,
                    "messages": [{"role": "user", "content": "Reply with OK."}],
                    "stream": false,
                    "max_tokens": 128
                }))
                .send()
                .await;
            match response {
                Ok(resp) => {
                    let status = resp.status();
                    match resp.bytes().await {
                        Ok(bytes) => classify(status, &bytes),
                        Err(e) if e.is_timeout() => "timeout",
                        Err(_) => "network_error",
                    }
                }
                Err(e) if e.is_timeout() => "timeout",
                Err(_) => "network_error",
            }
        } else {
            "skipped"
        };
        println!(
            "{} -> {target} catalog={listed} probe={result}",
            aliases.join(", ")
        );
        ok &= if probe {
            result == "ok"
        } else {
            listed == "listed"
        };
    }
    ok
}
