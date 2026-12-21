//! Directory discovery and bounded, opt-in compatibility probes. Never forward user prompts.
pub(crate) mod probe;
use crate::Config;
use reqwest::StatusCode;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

pub fn classify(status: StatusCode, body: &[u8]) -> &'static str {
    match status {
        StatusCode::GONE => "retired",
        StatusCode::NOT_FOUND
            if String::from_utf8_lossy(body)
                .to_ascii_lowercase()
                .contains("not found for account") =>
        {
            "not_found_for_key"
        }
        StatusCode::NOT_FOUND => "not_found",
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => "unauthorized",
        StatusCode::TOO_MANY_REQUESTS => "rate_limited",
        StatusCode::BAD_REQUEST if String::from_utf8_lossy(body).contains("DEGRADED") => "degraded",
        StatusCode::BAD_REQUEST => "invalid_request",
        StatusCode::SERVICE_UNAVAILABLE => "capacity",
        StatusCode::GATEWAY_TIMEOUT => "gateway_timeout",
        StatusCode::BAD_GATEWAY => "bad_gateway",
        _ if status.is_success() => {
            let v = serde_json::from_slice::<Value>(body).unwrap_or_default();
            if v["choices"][0]["message"]["content"]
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

#[derive(Default)]
pub struct Options {
    pub model: Option<String>,
    pub checks: Vec<String>,
    pub max_requests: Option<usize>,
    pub timeout: Option<u32>,
    pub reasoning_effort: Option<String>,
    pub key_index: usize,
    pub json: bool,
}

#[derive(Default)]
struct Directory {
    models: Option<HashSet<String>>,
    pause: Option<&'static str>,
}

async fn directory(client: &reqwest::Client, c: &Config) -> Directory {
    let Ok(resp) = client
        .get(format!("{}/v1/models", c.base_url.trim_end_matches('/')))
        .timeout(Duration::from_secs(c.health_check.timeout_seconds))
        .send()
        .await
    else {
        return Directory::default();
    };
    let pause = if resp.status() == StatusCode::TOO_MANY_REQUESTS {
        Some("catalog_rate_limited")
    } else if resp.headers().contains_key("retry-after") {
        Some("catalog_retry_after")
    } else {
        None
    };
    let models = if resp.status().is_success() {
        resp.json::<Value>().await.ok().and_then(|value| {
            Some(
                value
                    .get("data")?
                    .as_array()?
                    .iter()
                    .filter_map(|v| v["id"].as_str().map(String::from))
                    .collect(),
            )
        })
    } else {
        None
    };
    Directory { models, pause }
}
pub async fn check(config: &Config, probe: bool) -> bool {
    let mut options = Options::default();
    if probe {
        options.checks.push("text".into());
    }
    run(config, &options).await
}
pub async fn run(c: &Config, opts: &Options) -> bool {
    let mut targets = BTreeMap::<&str, Vec<&str>>::new();
    for (alias, target) in &c.model_aliases {
        targets.entry(target).or_default().push(alias);
    }
    for (primary, backups) in &c.model_fallbacks {
        targets.entry(primary).or_insert_with(|| vec!["primary"]);
        for backup in backups {
            targets.entry(backup).or_default().push("fallback");
        }
    }
    if let Some(name) = &opts.model {
        let id = c.model_aliases.get(name).unwrap_or(name);
        targets.retain(|k, _| *k == id);
        targets.entry(id).or_default();
    }
    let planned = targets.len().saturating_mul(opts.checks.len());
    let reject = |reason: &str| {
        eprintln!("{reason}");
        if opts.json {
            println!(
                "{}",
                json!({"error":reason,"ok":false,"complete":false,"planned_requests":planned,"sent_requests":0,"results":[]})
            );
        }
        false
    };
    if !opts.checks.is_empty() {
        eprintln!("Planned inference requests: {planned}");
        if planned == 0 {
            return reject("No probe targets. Specify --model or configure aliases.");
        }
        if opts.max_requests.is_some_and(|max| planned > max) {
            return reject("Probe request budget exceeded");
        }
        if opts.key_index >= c.keys.len() {
            return reject("Key index out of range");
        }
    }
    let client = reqwest::Client::builder()
        .retry(reqwest::retry::never())
        .tcp_keepalive(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("HTTP client");
    let Directory {
        models: catalog,
        pause,
    } = directory(&client, c).await;
    if !opts.json {
        match &catalog {
            Some(ids) => println!("catalog models={}", ids.len()),
            None => eprintln!("catalog unavailable"),
        }
    }
    let mut ok = catalog.is_some();
    let mut results = vec![];
    let mut sent = 0;
    let mut stop_key = false;
    for (target, mut aliases) in targets {
        aliases.sort_unstable();
        aliases.dedup();
        let listed = match &catalog {
            None => "unknown",
            Some(ids) if ids.contains(target) => "listed",
            _ => "missing",
        };
        let mut stop_target = false;
        let checks = if opts.checks.is_empty() {
            vec!["catalog"]
        } else {
            opts.checks.iter().map(String::as_str).collect()
        };
        for check in checks {
            let mut row = if check == "catalog" {
                ok &= listed == "listed";
                json!({"result":"skipped"})
            } else if let Some(reason) = pause {
                json!({"result":"unknown","skipped":reason})
            } else if stop_key || stop_target {
                json!({"result":"unknown","skipped":if stop_key{"key_unavailable"}else{"model_unavailable"}})
            } else {
                sent += 1;
                let row = probe::one(
                    &client,
                    &c.base_url,
                    &c.keys[opts.key_index],
                    opts,
                    target,
                    check,
                )
                .await;
                let result = row["result"].as_str().unwrap();
                ok &= result == "ok";
                stop_key = row["retry_after"].as_bool() == Some(true)
                    || matches!(result, "rate_limited" | "unauthorized");
                stop_target = matches!(
                    result,
                    "retired" | "not_found_for_key" | "not_found" | "degraded"
                );
                row
            };
            row["capability"] = json!(if row["result"] == "ok" {
                "verified"
            } else {
                "unknown"
            });
            row["model"] = json!(target);
            row["aliases"] = json!(aliases);
            row["catalog"] = json!(listed);
            row["check"] = json!(check);
            if !opts.json {
                if let Some(reason) = row["skipped"].as_str() {
                    eprintln!("{target} {check} skipped: {reason}");
                }
                println!(
                    "{} -> {target} catalog={listed} probe={} check={check} elapsed_ms={}",
                    aliases.join(", "),
                    row["result"].as_str().unwrap(),
                    row["elapsed_ms"]
                );
            }
            results.push(row);
        }
    }
    let complete = sent == planned && (planned != 0 || catalog.is_some());
    ok &= complete;
    if opts.json {
        println!(
            "{}",
            json!({"timestamp":time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339).ok(),"catalog_models":catalog.as_ref().map(HashSet::len),"planned_requests":planned,"sent_requests":sent,"complete":complete,"results":results,"ok":ok})
        );
    }
    ok
}
