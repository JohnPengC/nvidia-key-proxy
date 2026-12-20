use reqwest::StatusCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, warn};

use crate::key_pool::{mask_key, KeyPool};

#[allow(dead_code)]
pub struct HealthChecker {
    key_pool: Arc<KeyPool>,
    base_url: String,
    interval: Duration,
    timeout: Duration,
    max_failures: usize,
    /// 恢复探测错误仅用于诊断，不影响原有冷却期限。
    probe_failures: std::sync::Mutex<std::collections::HashMap<String, usize>>,
    /// 该 key 的*连续探测 401* 计数。401 是"该 key 被上游拒绝"的确定性信号
    ///（与 403 不同——后者可能是账户/区域门控，对一个完全有效的 key 也会
    /// 出现）。连续 `max_failures` 次探测 401 即确诊 key 已失效/过期，由
    /// `KeyPool::mark_expired` 永久除名。探测成功（2xx）时重置为 0；其它非
    /// 2xx（403/429/5xx）不增不减。
    probe_401s: std::sync::Mutex<std::collections::HashMap<String, usize>>,
    client: reqwest::Client,
    /// 启动健康检查已完成的读门。`run_startup` 在退出前（无论成功与否）把它
    /// 置 true；`/health` 路由在它为 false 时返回 503、为 true 后再看活跃密钥数。这让
    /// 负载均衡器/探针能在代理尚未对池做完一次初始清点时把它摘掉，而不是在
    /// 启动期把流量打到尚未验证的 key 上。
    ready: Arc<AtomicBool>,
}

impl HealthChecker {
    pub fn new(
        key_pool: Arc<KeyPool>,
        base_url: String,
        interval_seconds: u64,
        timeout_seconds: u64,
        max_consecutive_failures: usize,
        ready: Arc<AtomicBool>,
    ) -> Self {
        let client = reqwest::Client::builder()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(timeout_seconds))
            .build()
            .expect("Failed to build reqwest client");
        Self {
            key_pool,
            base_url: base_url.trim_end_matches('/').to_string(),
            interval: Duration::from_secs(interval_seconds),
            timeout: Duration::from_secs(timeout_seconds),
            max_failures: max_consecutive_failures,
            probe_failures: std::sync::Mutex::new(std::collections::HashMap::new()),
            probe_401s: std::sync::Mutex::new(std::collections::HashMap::new()),
            client,
            ready,
        }
    }

    /// `/health` 路由查询此值：启动健康检查完成前为 false。
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Relaxed)
    }

    /// 启动时跑一次，检查所有 key。
    pub async fn run_startup(&self) {
        info!("正在对所有 key 执行启动健康检查");
        if let Err(e) = self.check_all_keys().await {
            error!("启动健康检查失败：{}", e);
        }
        // 无论本轮成功还是出错，启动清点都已结束 —— 让 `/health` 放行。出错时
        // 不阻塞就绪：`check_all_keys` 自己的错误已记日志、每个 key 的状态保持
        // 不变（见其分支），池子仍可正常服务，只是没拿到启动期的探测信号。
        self.ready.store(true, Ordering::Relaxed);
    }

    /// 周期性检查因认证失败禁用的密钥。
    /// `stop` 用于优雅关停这个后台循环。
    pub async fn run_bad_key_checker(&self, stop: Arc<tokio::sync::Notify>) {
        let mut interval = tokio::time::interval(self.interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    if let Err(e) = self.check_bad_keys().await {
                        error!("坏 key 检查轮失败：{}", e);
                    }
                }
                _ = stop.notified() => {
                    info!("坏 key 检查器正在停止");
                    break;
                }
            }
        }
    }

    async fn check_all_keys(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let keys: Vec<String> = {
            let read_guard = self.key_pool.inner.read().await;
            read_guard.keys().cloned().collect()
        };

        for key_str in keys {
            match self.probe_key(&key_str).await {
                Ok(status) if status.is_success() => {
                    // 目录连通不证明推理凭证和额度可用。
                }
                Ok(status) => {
                    // 不要惩罚 key：NVIDIA 的 /v1/models 对一个完全有效的 key
                    // 也可能返回 403/401（账户/区域门控）。这里冷却会把池子抽干。
                    // 只记日志、不动 key 的状态。
                    warn!(key = %mask_key(&key_str), status = %status, "启动探测非 2xx；保持 key 状态不变");
                }
                Err(e) => {
                    warn!(key = %mask_key(&key_str), error = %e, "启动探测出错；保持 key 状态不变");
                }
            }
        }
        Ok(())
    }

    /// 只对禁用密钥发起恢复探测。
    async fn check_bad_keys(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Cooling 由截止时间驱动，目录探测不得改变 Retry-After。
        let disabled_keys = self.key_pool.get_disabled_keys().await;
        for key_str in &disabled_keys {
            self.recover_one(key_str).await;
        }
        Ok(())
    }

    /// 只探测因认证失败禁用的密钥。网络错误不得延长其恢复时间。
    async fn recover_one(&self, key_str: &str) {
        match self.probe_key(key_str).await {
            Ok(status) if status.is_success() => {
                self.reset_probe_failures(key_str);
                self.key_pool.recover_disabled(key_str).await;
            }
            Ok(status) if status == StatusCode::UNAUTHORIZED => {
                // 401 是探测端点对"该 key 被上游拒绝"的确定性信号（区别于
                // 403 账户/区域门控）。连续 `max_failures` 次 401 即确诊 key
                // 已失效/过期 → 永久除名并明确上报，避免它在 Disabled 状态
                // 里无限探测、无限占着池位却从未被识别。
                let count = {
                    let mut map = self.probe_401s.lock().unwrap();
                    let c = map.entry(key_str.to_string()).or_insert(0);
                    *c += 1;
                    *c
                };
                warn!(key = %mask_key(key_str), status = %status, consecutive_401s = count, max_failures = self.max_failures, "恢复探测返回 401");
                if self.max_failures > 0
                    && count >= self.max_failures
                    && self.key_pool.mark_expired(key_str).await
                {
                    self.reset_probe_failures(key_str);
                    warn!(
                        key = %mask_key(key_str),
                        "探测连续 {} 次 401：判定该 key 已过期失效，已永久移出轮询（不再探测）。请从 config.toml 的 keys 中删除该 key",
                        self.max_failures
                    );
                }
            }
            Ok(status) => {
                warn!(key = %mask_key(key_str), status = %status, "恢复探测非 2xx，保持原状态");
            }
            Err(e) => {
                let count = {
                    let mut map = self.probe_failures.lock().unwrap();
                    let c = map.entry(key_str.to_string()).or_insert(0);
                    *c += 1;
                    *c
                };
                warn!(key = %mask_key(key_str), error = %e, probe_errors = count, max_failures = self.max_failures, "恢复探测出错");
                if self.max_failures > 0 && count >= self.max_failures {
                    warn!(key=%mask_key(key_str),"禁用密钥连续探测失败，保留原有恢复时间");
                    self.reset_probe_failures(key_str);
                }
            }
        }
    }

    fn reset_probe_failures(&self, key_str: &str) {
        self.probe_failures.lock().unwrap().remove(key_str);
        self.probe_401s.lock().unwrap().remove(key_str);
    }

    async fn probe_key(
        &self,
        key: &str,
    ) -> Result<StatusCode, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{}/v1/models", self.base_url);
        let resp = self
            .client
            .get(&url)
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {}", key))
            .send()
            .await?;
        Ok(resp.status())
    }
}
