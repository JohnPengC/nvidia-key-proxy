use nvidia_key_proxy::{
    catalog::Options,
    routing::{self, Requirements},
    Config,
};
use std::collections::HashSet;

pub enum Mode {
    Serve,
    Validate,
    Explain {
        model: String,
        needs: Requirements,
        tokens: Option<u64>,
        json: bool,
    },
    Check(Options),
}

impl Mode {
    pub fn parse(args: &[String]) -> Option<Self> {
        if args.is_empty() {
            return Some(Self::Serve);
        }
        if args == ["--validate"] {
            return Some(Self::Validate);
        }
        let mut it = args.iter().map(String::as_str);
        let explain = match it.next()? {
            "--explain-route" => true,
            "--check-config" => false,
            _ => return None,
        };
        let mut options = Options::default();
        let mut model = None;
        let mut needs = Requirements::default();
        let mut tokens = None;
        let value = |s: &str| !s.trim().is_empty() && !s.starts_with('-');
        if explain {
            model = Some(it.next().filter(|s| value(s))?.to_owned());
        }
        let mut seen = HashSet::new();
        let mut probe = false;
        while let Some(flag) = it.next() {
            if !seen.insert(flag) {
                return None;
            }
            match flag {
                "--json" => options.json = true,
                "--requires" if explain => needs = Requirements::parse(it.next()?)?,
                "--prompt-tokens" if explain => tokens = Some(it.next()?.parse().ok()?),
                "--probe" if !explain => probe = true,
                "--model" if !explain => {
                    options.model = Some(it.next().filter(|s| value(s))?.to_owned())
                }
                "--max-probe-requests" if !explain => {
                    options.max_requests = Some(it.next()?.parse().ok()?)
                }
                "--probe-reasoning-effort" if !explain => {
                    let effort = it.next()?;
                    if !matches!(effort, "low" | "high" | "max") {
                        return None;
                    }
                    options.reasoning_effort = Some(effort.into());
                }
                "--probe-timeout-seconds" if !explain => {
                    options.timeout = Some(it.next()?.parse::<std::num::NonZeroU32>().ok()?.get());
                }
                "--key-index" if !explain => {
                    options.key_index = it.next()?.parse::<usize>().ok()?.checked_sub(1)?
                }
                "--checks" if !explain => {
                    for check in it.next()?.split(',') {
                        if !matches!(
                            check,
                            "text" | "stream" | "tools" | "json" | "schema" | "long"
                        ) {
                            return None;
                        }
                        if !options.checks.iter().any(|s| s == check) {
                            options.checks.push(check.into());
                        }
                    }
                }
                _ => return None,
            }
        }
        if let Some(model) = model {
            return Some(Self::Explain {
                model,
                needs,
                tokens,
                json: options.json,
            });
        }
        if options.reasoning_effort.is_some() && (!probe || options.model.is_none()) {
            return None;
        }
        if !probe
            && [
                "--checks",
                "--key-index",
                "--max-probe-requests",
                "--probe-timeout-seconds",
            ]
            .iter()
            .any(|s| seen.contains(s))
        {
            return None;
        }
        if probe && options.checks.is_empty() {
            options.checks.push("text".into());
        }
        Some(Self::Check(options))
    }

    pub async fn run(&self, c: &Config) -> bool {
        match self {
            Self::Validate => {
                println!("Configuration valid (local only).");
                true
            }
            Self::Explain {
                model,
                needs,
                tokens,
                json,
            } => {
                let plan = routing::explain(c, model, needs, *tokens);
                let order = plan["order"].as_array().unwrap();
                if *json {
                    println!("{plan}");
                } else {
                    println!("Static route for {model} (no live health or cooldown data)");
                    println!(
                        "order={} retries={} total_timeout_s={}",
                        order
                            .iter()
                            .filter_map(|v| v.as_str())
                            .collect::<Vec<_>>()
                            .join(" -> "),
                        plan["max_retries"],
                        plan["total_timeout_seconds"]
                    );
                    for row in plan["targets"].as_array().unwrap() {
                        print!(
                            "{} prompt_limit={} ",
                            row["model"].as_str().unwrap(),
                            row["prompt_limit"]
                        );
                        if let Some(skip) = row["skip"].as_str() {
                            println!("skip={skip}");
                        } else {
                            println!(
                                "header_timeout_s={} within_attempt_budget={}",
                                row["header_timeout_seconds"], row["within_attempt_budget"]
                            );
                        }
                    }
                }
                !order.is_empty()
            }
            Self::Check(options) => nvidia_key_proxy::catalog::run(c, options).await,
            Self::Serve => unreachable!(),
        }
    }
}
