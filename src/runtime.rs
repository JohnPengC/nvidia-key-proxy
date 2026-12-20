//! 请求只在入口取一次代理快照。配置监视与历史采样不持有跨请求的锁。
use crate::{metrics, AppState, Config, Proxy};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::sync::RwLock;

pub(crate) struct Runtime {
    pub current: RwLock<Current>,
    pub probe_changed: tokio::sync::watch::Sender<()>,
    pub probes: RwLock<std::collections::HashMap<String, serde_json::Value>>,
    pub history: RwLock<VecDeque<[u64; 4]>>,
}
pub(crate) struct Current {
    pub config: Config,
    pub proxy: Arc<Proxy>,
    pub version: u64,
    pub status: &'static str,
    pub changed: i64,
}
impl Runtime {
    pub fn new(config: &Config, proxy: Proxy) -> Self {
        Self {
            probe_changed: tokio::sync::watch::channel(()).0,
            probes: Default::default(),
            current: RwLock::new(Current {
                config: config.clone(),
                proxy: Arc::new(proxy),
                version: 1,
                status: "active",
                changed: time::OffsetDateTime::now_utc().unix_timestamp(),
            }),
            history: RwLock::new(VecDeque::with_capacity(121)),
        }
    }
    pub async fn proxy(&self) -> Arc<Proxy> {
        self.current.read().await.proxy.clone()
    }
}

fn compatible(old: &Config, next: &Config) -> bool {
    let mut allowed = old.clone();
    macro_rules! hot {
        ($($field:ident),+ $(,)?) => {
            $(allowed.$field.clone_from(&next.$field);)+
        };
    }
    hot!(
        keys,
        model_aliases,
        model_fallbacks,
        model_capabilities,
        model_fallback_timeout_seconds,
        model_header_timeout_seconds,
        alias_fallback_timeout_seconds,
        slow_model,
        scheduled_probe,
        retry,
        request_timeout_seconds,
        request_timeout_streaming_seconds,
        concurrency_limit_per_model,
        concurrency_queue_timeout_ms,
        retry_jitter_ms,
        retry_on_500,
        retry_on_503,
        probe_before_503_retry,
        empty_shell_pre_clamp_max_tokens,
        empty_shell_no_retry_prompt_tokens,
        empty_shell_retry_attempts,
        retry_on_empty_shell,
        empty_shell_retry_max_tokens,
        empty_shell_probe_before_retry,
        empty_shell_retry_backoff_base_ms,
        empty_shell_retry_backoff_max_ms,
        request_max_prompt_tokens,
        request_max_prompt_tokens_per_model,
        max_tokens_max,
        inject_stream_usage,
        synthesize_empty_choices,
        est_image_token_cost,
        est_audio_token_per_kb,
        est_audio_token_cap,
        est_unknown_part_token_cap
    );
    allowed.rate_limiter.token_wait_ms = next.rate_limiter.token_wait_ms;
    allowed == *next
}

impl AppState {
    async fn rejected(&self, reason: &'static str) {
        self.runtime.current.write().await.status = reason;
        metrics::record_reload(reason);
        tracing::warn!(reason, "配置更新未应用，沿用上一版");
    }

    pub async fn reload(&self, next: Config) -> Result<(), &'static str> {
        if next.validate().is_err() {
            self.rejected("invalid").await;
            return Err("invalid");
        }
        let mut cur = self.runtime.current.write().await;
        if !compatible(&cur.config, &next) {
            drop(cur);
            self.rejected("restart_required").await;
            return Err("restart_required");
        }
        cur.status = "active";
        if cur.config == next {
            return Ok(());
        }
        if cur.config.keys != next.keys {
            self.key_pool.reconcile(&next.keys).await;
        }
        if cur.config.scheduled_probe != next.scheduled_probe || cur.config.keys != next.keys {
            self.runtime.probe_changed.send_replace(());
            self.runtime.probes.write().await.clear();
        }
        let proxy = cur.proxy.reconfigured(&next);
        cur.config = next;
        cur.proxy = Arc::new(proxy);
        cur.version += 1;
        cur.changed = time::OffsetDateTime::now_utc().unix_timestamp();
        metrics::record_reload("applied");
        tracing::info!(version = cur.version, "配置更新已应用");
        Ok(())
    }

    /// 两次相同读取后应用，可识别原子替换、同长度编辑及损坏后恢复。
    pub async fn monitor(self) {
        let explicit = std::env::var_os("NVIDIA_CONFIG_PATH");
        let path =
            std::path::PathBuf::from(explicit.clone().unwrap_or_else(|| "config.toml".into()));
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last = None;
        let mut handled = false;
        let mut seen = explicit.is_some();
        let mut tick = 0u8;
        loop {
            timer.tick().await;
            if tick == 0 {
                let mut history = self.runtime.history.write().await;
                if history.len() == 121 {
                    history.pop_front();
                }
                history.push_back(metrics::sample());
            }
            tick = (tick + 1) % 5;
            let input = tokio::fs::read_to_string(&path).await.map_err(|e| e.kind());
            if input == Err(std::io::ErrorKind::NotFound) && !seen {
                continue;
            }
            seen = true;
            if last.as_ref() != Some(&input) {
                last = Some(input);
                handled = false;
                continue;
            }
            if handled {
                continue;
            }
            handled = true;
            let Ok(source) = input else {
                self.rejected("unreadable").await;
                continue;
            };
            let parsed = Config::from_source(&source).ok();
            if let Some(next) = parsed {
                let _ = self.reload(next).await;
            } else {
                self.rejected("invalid").await;
            }
        }
    }
}
