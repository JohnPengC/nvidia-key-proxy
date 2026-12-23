use crate::quota::{Quotas, Wait};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
mod bucket;
use bucket::wait_for_refill;
pub use bucket::{ConsumeError, TokenBucket};
use tracing::{info, warn};

use crate::config::Config;

/// 对 API key 做掩码以便展示：前 4 个字符 + "***" + 后 4 个字符。
/// 若 key 不超过 8 个字符，则返回 "***"。
pub fn mask_key(key: &str) -> String {
    let chars: Vec<char> = key.chars().collect();
    if chars.len() <= 8 {
        return "***".to_string();
    }
    let first: String = chars.iter().take(4).collect();
    let last: String = chars.iter().skip(chars.len() - 4).collect();
    format!("{}***{}", first, last)
}

/// 与 `Config::validate` 一致的 placeholder/fake key 判定。运行时 admin
/// 加 key 的门槛不能只查长度——否则启动门禁拦下的 dummy key 可以经
/// admin API 绕回来。
pub fn looks_like_placeholder_key(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    k.contains("fake")
        || k.contains("dummy")
        || k.contains("test")
        || k.contains("example")
        || k.contains("placeholder")
}

/// Key 的唯一标识（字符串放在 Arc 里以避免克隆）。
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct KeyId(pub Arc<String>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub enum KeyState {
    Active,
    Cooling {
        ready_at: Instant,
    },
    /// 多次鉴权失败后被禁用。`ready_at` 是一个兜底过期时间：
    /// 如果健康探测一直没能恢复该 key（探测端点本身不可用，或探测持续失败），
    /// `cool_down_task` 会在 `ready_at` 到期后重新激活该 key —— 这样在探测
    /// 全部失败时，池也不会永久收缩到零。
    Disabled {
        ready_at: Instant,
    },
    /// 健康探测连续多次（`health_check.max_consecutive_failures`）拿到 401 —
    /// 确诊 key 已失效/过期。与 `Disabled` 不同：**永久**排除——不参与冷却
    /// 计时、不再被探测、也不会被 `cool_down_task` 自动恢复；只能由用户从
    /// 配置中删除后重启、或经 admin API 显式加回来。`acquire` 只选 `Active`，
    /// 天然不会选中它。被置为该状态时会打 warn 日志（含掩码 key），提示
    /// 用户从 `config.toml` 清理。
    Expired,
}

/// 每个 key 存储的内部状态。
#[derive(Debug)]
pub struct InnerKeyState {
    pub key: Arc<String>,
    pub state: KeyState,
    pub weight: u32, // 打分选择时的惩罚倍数
    pub fail_count: u32,
    pub last_success: Option<Instant>,
    pub bucket: TokenBucket,
    attempts: u64,
    limited: u64,
}

impl InnerKeyState {
    fn available(&self) -> bool {
        matches!(self.state, KeyState::Active)
    }
}

/// 全局单调自增的句柄 ID 分配器。不能复用 Arc 指针作身份：运行时删/加 key
/// 后内存可能被复用，新 key 的句柄会撞上 `tried_key_hashes` 里的陈旧指针
/// 哈希而被误排除（ABA）。
static NEXT_HANDLE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// 指向某个 key 状态的公开句柄（可低成本克隆）。
#[derive(Debug, Clone)]
pub struct KeyStateHandle {
    // 每次新增密钥都有独立的撤销信号，删除后再添加也不能复用旧句柄。
    revoked: tokio::sync::watch::Sender<bool>,
    pub(crate) inner: Arc<RwLock<InnerKeyState>>,
    /// 稳定身份标识；见 `identity()`。
    id: u64,
    /// 当前持有该 key 的请求数（已获取但尚未归还）。放在 `inner` 之外，这样
    /// 我们可以同步更新它，而不必去锁那个 async RwLock。
    pub(crate) in_flight: Arc<std::sync::atomic::AtomicU32>,
}

impl KeyStateHandle {
    /// 以 owned String 返回该 key。
    ///
    /// 走 async 的 `read()` 路径而非 `blocking_read()`——后者在 tokio
    /// runtime worker 线程里调用会 panic（正是我们此前踩过的那个 panic）。
    /// tokio 的 `RwLock` 永不中毒，所以这里 `read().await` 既安全又正确。
    pub async fn key(&self) -> String {
        let guard = self.inner.read().await;
        (*guard.key).clone()
    }

    #[allow(dead_code)]
    pub(crate) async fn dispatched(&self) {
        self.inner.write().await.attempts += 1;
    }
    pub async fn key_masked(&self) -> String {
        mask_key(&self.key().await)
    }

    pub async fn state(&self) -> KeyState {
        self.inner.read().await.state
    }

    /// 当前连续的鉴权/403 失败计数。
    pub async fn fail_count(&self) -> u32 {
        self.inner.read().await.fail_count
    }

    pub async fn set_state(&self, state: KeyState) {
        let mut guard = self.inner.write().await;
        guard.state = state;
    }

    pub async fn weight(&self) -> u32 {
        self.inner.read().await.weight
    }

    pub async fn add_weight(&self, delta: i32) {
        let mut guard = self.inner.write().await;
        let w = guard.weight as i32 + delta;
        guard.weight = if w > 0 { w as u32 } else { 1 };
    }

    pub async fn reset_weight(&self) {
        let mut guard = self.inner.write().await;
        guard.weight = 1;
    }

    pub async fn increment_fail(&self) {
        let mut guard = self.inner.write().await;
        guard.fail_count += 1;
    }

    /// 单次写锁内完成 `mark_failure` 的全部状态变更：递增失败计数、（若未到
    /// 阈值且非 Disabled）权重减半、在达到阈值时转 `Disabled`。返回
    /// `(new_fail_count, already_disabled, disabled_now)`，让调用方在锁外
    /// 发布 notifier / 做日志，避免在热路径上串行 4 次 async 锁获取。
    ///
    /// `disable_after` 即 `Disabled { ready_at }` 的相对时长；由 `KeyPool`
    /// 从 `config.cooldown.max_seconds` 传入，使本方法不依赖配置句柄。
    pub async fn record_failure_and_maybe_disable(
        &self,
        threshold: u32,
        disable_after: Duration,
    ) -> (u32, bool, bool) {
        let mut guard = self.inner.write().await;
        // 迟到的鉴权失败不能把限流冷却改成探测成功即可解除的禁用。
        if matches!(guard.state, KeyState::Cooling { .. } | KeyState::Expired) {
            return (guard.fail_count, false, false);
        }
        guard.fail_count += 1;
        let fail_count = guard.fail_count;
        if matches!(guard.state, KeyState::Disabled { .. }) {
            return (fail_count, true, false);
        }
        // 即便没到阈值也把权重减半，这样重试序列里下次 acquire 不太可能再
        // 选中同一个坏 key。`w.max(1)/2` 保持与旧 `add_weight` 路径一致的
        // 整数除法语义（w=1 时 delta=0，权重不下穿到 0）。
        let w = guard.weight as i32;
        let delta = -(w.max(1) / 2);
        let nw = w + delta;
        guard.weight = if nw > 0 { nw as u32 } else { 1 };
        if fail_count >= threshold {
            guard.state = KeyState::Disabled {
                ready_at: Instant::now() + disable_after,
            };
            return (fail_count, false, true);
        }
        (fail_count, false, false)
    }

    pub async fn reset_fail(&self) {
        let mut guard = self.inner.write().await;
        guard.fail_count = 0;
    }

    pub async fn set_last_success(&self) {
        let mut guard = self.inner.write().await;
        guard.last_success = Some(Instant::now());
    }

    // ── 在途计数 ────────────────────────────────────────────────────

    pub fn inc_in_flight(&self) {
        self.in_flight
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    pub fn dec_in_flight(&self) {
        self.in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
    pub fn in_flight(&self) -> u32 {
        self.in_flight.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// 该句柄的稳定身份标识：创建时分配的单调自增 ID。两个句柄指向同一个
    /// key 槽位（克隆而来）时相等；与内存地址无关，因此不受运行时删/加 key
    /// 造成的 Arc 指针复用（ABA）影响。
    pub fn identity(&self) -> u64 {
        self.id
    }

    /// 在截止时间前尝试从该 key 的桶里消费一个令牌。
    /// 在截止时间前消费成功返回 `true`；截止时间到仍未成功返回 `false`。
    /// 调用方在收到 `false` 时应丢弃该 key 句柄并去获取另一个。
    pub async fn try_consume_token(&self, timeout_ms: u64) -> bool {
        self.try_consume_for(timeout_ms, None).await.is_ok()
    }

    pub(crate) fn revoked(&self) -> bool {
        *self.revoked.borrow()
    }

    pub(crate) async fn try_consume_for(
        &self,
        timeout_ms: u64,
        quotas: Option<&std::sync::Mutex<Quotas>>,
    ) -> Result<(), Wait> {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        loop {
            let wait = {
                let state = self.inner.read().await;
                if self.revoked() || !state.available() {
                    return Err(Wait::Key(Duration::ZERO));
                }
                state
                    .bucket
                    .consume_checked(
                        1.,
                        quotas.map(|q| (q, state.key.as_str())),
                        Some(&self.revoked),
                    )
                    .await
            };
            let Err(reason) = wait else { return Ok(()) };
            let mut removed = self.revoked.subscribe();
            if *removed.borrow_and_update() {
                return Err(Wait::Key(Duration::ZERO));
            }
            tokio::select! {
                _ = removed.changed() => return Err(Wait::Key(Duration::ZERO)),
                ready = wait_for_refill(reason.duration(), deadline) => {
                    if !ready { return Err(reason); }
                }
            }
        }
    }

    /// 该 key 桶中当前可用令牌数。
    pub async fn available_tokens(&self) -> f64 {
        let guard = self.inner.read().await;
        guard.bucket.available_tokens().await
    }
}

/// 为 `key_str` 构造一个全新的 `KeyStateHandle`，带一个满的令牌桶和
/// `Active` 状态。`KeyPool::new`（启动初始化）和 `add_key`（运行时注入 key）
/// 都共用它，两条路径构造出的句柄完全一致。
fn make_handle(config: &Config, key_str: &str) -> KeyStateHandle {
    // `qps_per_key = 0` 的语义是**关闭 per-key 限流**（运维常见直觉：0 即不限制），
    // 不是偷偷换成 1 QPS（这是此前版本的 footgun —— 配 `qps_per_key=0` "想不限流"
    // 的部署实际被夹成 1 QPS，高并发下静默节流）。我们用"桶容量极大 + 补充速率为
    // 正无穷"显式实现无限通行：`refill_locked` 里 `(toks + elapsed * INF).min(cap)`
    // 把 toks 恒拉满 cap，任何 `try_consume(1)` 必得 Ok。`burst` 在此模式下一并
    // 抬为 `u32::MAX` 容量以免起跑前桶就空着。finite 且 >0 走原 token 桶。
    let (burst_cap, refill) = if config.rate_limiter.qps_per_key <= 0.0 {
        (u32::MAX, f64::INFINITY)
    } else {
        (
            if config.rate_limiter.burst == 0 {
                1u32
            } else {
                config.rate_limiter.burst as u32
            },
            config.rate_limiter.qps_per_key,
        )
    };
    let bucket = TokenBucket::new(burst_cap, refill);
    KeyStateHandle {
        revoked: tokio::sync::watch::Sender::new(false),
        inner: Arc::new(RwLock::new(InnerKeyState {
            key: Arc::new(key_str.to_string()),
            state: KeyState::Active,
            weight: 1,
            fail_count: 0,
            last_success: None,
            bucket,
            attempts: 0,
            limited: 0,
        })),
        id: NEXT_HANDLE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        in_flight: Arc::new(std::sync::atomic::AtomicU32::new(0)),
    }
}

pub struct KeyPool {
    pub(crate) quotas: Option<std::sync::Mutex<Quotas>>,
    /// key 字符串到句柄的映射
    pub(crate) inner: RwLock<HashMap<String, KeyStateHandle>>,
    config: Config,
    /// 用于广播状态变化（可选）。
    pub_notifier: tokio::sync::broadcast::Sender<KeyStateHandle>,
    /// `/health` 用来判断"池子是否还有活跃 key"的同步缓存。由
    /// `refresh_readiness` 每个扫描周期写入（S6）。`None` 表示未挂载（如
    /// 单元测试构造的 KeyPool），`/health` 路径不会查它。
    active_keys_cached: Option<std::sync::Arc<std::sync::atomic::AtomicI64>>,
}

impl KeyPool {
    pub fn new(config: &Config) -> Self {
        let (tx, _) = tokio::sync::broadcast::channel(16);
        let mut inner = HashMap::new();
        // 初始化 keys
        for key_str in &config.keys {
            let handle = make_handle(config, key_str);
            inner.insert(key_str.clone(), handle);
        }
        Self {
            quotas: Quotas::new(config),
            inner: RwLock::new(inner),
            config: config.clone(),
            pub_notifier: tx,
            active_keys_cached: None,
        }
    }

    /// 挂载 `/health` 用的活跃 key 计数缓存。`refresh_readiness` 会在每个扫描
    /// 周期把它刷成最新 active 计数。AppState 在构造后立即调用一次。
    pub fn set_active_keys_cache(&mut self, cache: std::sync::Arc<std::sync::atomic::AtomicI64>) {
        self.active_keys_cached = Some(cache);
    }

    /// 通过打分选择获取最佳 key。获取后，调用方在请求完成时（无论成功还是
    /// 失败）**必须**调用 `handle.dec_in_flight()`。
    ///
    /// 打分优先选择可用令牌更多、在途请求更少的 key。多个 key 同分时随机打破
    /// 平局。`weight` < 1 的 key（经 `mark_failure` 惩罚过）会按比例扣分。
    ///
    /// 没有活跃 key 时返回 `None`。
    pub async fn acquire(&self) -> Option<KeyStateHandle> {
        self.acquire_excluding(&[]).await
    }

    /// 与 `acquire` 类似，但绝不会返回指针哈希落在 `exclude_hashes` 中的 key。
    /// 重试/令牌饥饿循环用它避免在本请求中再次选中刚刚失败的 key：否则刚失败的
    /// key 在下一轮循环里可能被再次选中（`mark_failure` 只把它的权重减半，
    /// 而非归零），白白浪费一个槽位和一次令牌消费尝试。没有活跃且未被排除的
    /// key 时返回 `None`。
    pub async fn acquire_excluding(&self, exclude_hashes: &[u64]) -> Option<KeyStateHandle> {
        let handles: Vec<KeyStateHandle> = {
            let read_guard = self.inner.read().await;
            read_guard.values().cloned().collect()
        };

        // 一次扫描选最高分，同分时用蓄水池抽样，避免对整个池排序。
        let mut best = None;
        let mut best_score = f64::NEG_INFINITY;
        let mut ties = 0usize;
        for handle in handles {
            if exclude_hashes.contains(&handle.identity()) {
                continue;
            }
            let guard = handle.inner.read().await;
            if !guard.available()
                || (self.config.max_concurrency_per_key > 0
                    && handle.in_flight() >= self.config.max_concurrency_per_key)
            {
                continue;
            }
            let score = guard.bucket.approx_available_tokens() / guard.bucket.capacity.max(1.)
                - handle.in_flight() as f64 * 0.15 / guard.weight.max(1) as f64;
            drop(guard);
            if score > best_score {
                best_score = score;
                ties = 1;
                best = Some(handle);
            } else if score == best_score {
                ties += 1;
                if fastrand::usize(..ties) == 0 {
                    best = Some(handle);
                }
            }
        }
        if let Some(handle) = &best {
            if handle
                .in_flight
                .try_update(
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                    |n| {
                        (self.config.max_concurrency_per_key == 0
                            || n < self.config.max_concurrency_per_key)
                            .then(|| n + 1)
                    },
                )
                .is_err()
            {
                return None;
            }
        }
        best
    }

    /// 返回池中最早的可重试时间。
    pub(crate) async fn retry_after(&self) -> Option<u64> {
        let handles: Vec<_> = self.inner.read().await.values().cloned().collect();
        let now = Instant::now();
        let mut earliest = None;
        for handle in handles {
            let state = handle.inner.read().await;
            let ready = match state.state {
                KeyState::Expired => continue,
                KeyState::Disabled { ready_at } | KeyState::Cooling { ready_at } => ready_at,
                KeyState::Active => now,
            };
            let delay = ready.saturating_duration_since(now).as_secs_f64().ceil() as u64;
            earliest = Some(earliest.map_or(delay, |prev: u64| prev.min(delay)));
        }
        earliest.map(|t| t.max(1))
    }

    pub(crate) async fn rate_limited(&self, key: &str, wait: Option<u64>) {
        let affected = self
            .quotas
            .as_ref()
            .map(|q| {
                q.lock().unwrap().cool_group(
                    key,
                    Duration::from_secs(wait.unwrap_or(self.config.cooldown.base_seconds)),
                )
            })
            .unwrap_or_else(|| vec![key.to_owned()]);
        if let Some(handle) = self.inner.read().await.get(key).cloned() {
            handle.inner.write().await.limited += 1;
        }
        for peer in affected {
            self.mark_bad(&peer, wait).await;
        }
    }
    /// 获取当前处于 Cooling 状态的所有 key（用于坏 key 恢复）。
    pub async fn get_bad_keys(&self) -> Vec<String> {
        // 先快照句柄，这样在逐个等待内部锁时不会持有外层锁。
        let handles: Vec<(String, KeyStateHandle)> = {
            let read_guard = self.inner.read().await;
            read_guard
                .iter()
                .map(|(k, h)| (k.clone(), h.clone()))
                .collect()
        };
        let mut bad = Vec::new();
        for (key_str, handle) in handles {
            let guard = handle.inner.read().await;
            if matches!(guard.state, KeyState::Cooling { .. }) {
                bad.push(key_str);
            }
        }
        bad
    }

    /// 获取当前处于 Disabled 状态的所有 key（用于健康探测恢复）。
    pub async fn get_disabled_keys(&self) -> Vec<String> {
        let handles: Vec<(String, KeyStateHandle)> = {
            let read_guard = self.inner.read().await;
            read_guard
                .iter()
                .map(|(k, h)| (k.clone(), h.clone()))
                .collect()
        };
        let mut disabled = Vec::new();
        for (key_str, handle) in handles {
            let guard = handle.inner.read().await;
            if matches!(guard.state, KeyState::Disabled { .. }) {
                disabled.push(key_str);
            }
        }
        disabled
    }

    /// 认证失败达到阈值时暂时禁用密钥。
    pub async fn mark_failure(&self, key_str: &str, threshold: u32) -> bool {
        let handle = {
            let read_guard = self.inner.read().await;
            read_guard.get(key_str).cloned()
        };
        let Some(handle) = handle else { return false };
        // 单次写锁内完成 increment + halve-weight + 按 threshold 转 Disabled。
        let disable_after = Duration::from_secs(self.config.cooldown.max_seconds);
        let (fail_count, already_disabled, disabled_now) = handle
            .record_failure_and_maybe_disable(threshold, disable_after)
            .await;
        if already_disabled {
            // 已禁用；无需再做什么（权重已是 1）。
            return true;
        }
        if disabled_now {
            let _ = self.pub_notifier.send(handle);
            warn!(
                key = %mask_key(key_str),
                fail_count,
                threshold,
                "连续 {} 次鉴权失败后禁用该 key；等待健康探测或过期恢复",
                fail_count
            );
            return true;
        }
        warn!(
            key = %mask_key(key_str),
            fail_count,
            threshold,
            "记录一次非限流鉴权失败（尚未禁用）",
        );
        false
    }

    /// 瞬态上游失败（500 `Failed to generate completions`、不带 Retry-After 的
    /// 503 容量耗尽）专用：**只降权、不冷却、不累加禁用计数**。
    ///
    /// 为什么不直接用 `mark_failure(threshold=u32::MAX)`：那条路径会累加
    /// `fail_count`，长时段瞬态暴雨里 u32 溢出（debug 下 panic / release 下
    /// wrap→ `fail_count >= threshold` 误判→ 把好 key 置 Disabled）。为什么
    /// 不用 `mark_bad`：那是 Cooling + `cool_down_task` 的 ready_at 安全网，
    /// 单 key 池里会让本次重试找不到任何 active key→ 502。瞬态失败希望的是
    /// 「multi-key 池优先换 key、单 key 池仍能续试」——降权重恰好满足：acquire
    /// 的加权随机按权重抽，单 key 时它的权重是唯一选项仍被选中；多 key 时
    /// 半权大幅降低再撞它的概率。`fail_count` 不动→ `mark_good`/`reactivate`
    /// 路径无需特殊清理。
    pub async fn mark_transient_failure(&self, key_str: &str) {
        let read_guard = self.inner.read().await;
        if let Some(handle) = read_guard.get(key_str).cloned() {
            drop(read_guard);
            // 在该 handle 的写锁内完成单次权重减半。状态不动（仍 Active）。
            {
                let mut guard = handle.inner.write().await;
                // 已 Disabled/Cooling 的 key 不再画蛇添足。
                if !matches!(guard.state, KeyState::Active) {
                    return;
                }
                let w = guard.weight as i32;
                let delta = -(w.max(1) / 2);
                let nw = w + delta;
                guard.weight = if nw > 0 { nw as u32 } else { 1 };
            }
            warn!(
                key = %mask_key(key_str),
                "瞬态上游失败；降权一半（不冷却、不计禁用阈值）",
            );
        }
    }

    /// 强制将一个 key 置于 `Disabled` 状态（当健康检查发现某 key 的恢复探测
    /// 连续 `max_consecutive_failures` 次报错时使用）。与 `mark_failure` 中的
    /// `Disabled` 转换逻辑一致。
    ///
    /// **S7**：若该 key 已是 Disabled，保留其**更长**的 ready_at 而非无条件盖
    /// `now + max_seconds`。否则一个持续不可达的 `/v1/models` 探针会让
    /// `recover_one` 每轮都把它推远一个 max_seconds、计数又清零、cool_down_task
    /// 的到期安全网永不触发，key 永久卡 Disabled、池子自我收缩。镜像 `mark_bad`
    /// 的"永不缩短"规则。
    pub async fn disable_key(&self, key_str: &str) {
        let read_guard = self.inner.read().await;
        if let Some(handle) = read_guard.get(key_str) {
            let handle = handle.clone();
            drop(read_guard);
            let base = self.config.cooldown.max_seconds;
            let new_ready_at = Instant::now() + Duration::from_secs(base);
            // 保留更长的既有 Disabled ready_at，避免反复探测失败时无脑后推。
            // 「取更长」的读-比较-写在同一把写锁内完成（并发 mark_bad/disable
            // 竞态下不会被较短的 ready_at 覆盖）。
            {
                let mut guard = handle.inner.write().await;
                let ready_at = match guard.state {
                    KeyState::Cooling { .. } | KeyState::Expired => return,
                    KeyState::Disabled { ready_at } if ready_at > new_ready_at => ready_at,
                    _ => new_ready_at,
                };
                guard.state = KeyState::Disabled { ready_at };
            }
            warn!(
                key = %mask_key(key_str),
                "健康探测强制禁用该 key（连续探测失败）"
            );
            let _ = self.pub_notifier.send(handle);
        }
        // gauge 刷新推迟到 cool_down_task（参见 mark_failure 的说明）。
    }

    /// 成功的健康探测后，重新激活一个此前被禁用的 key。
    pub async fn recover_disabled(&self, key_str: &str) {
        let handle = self.inner.read().await.get(key_str).cloned();
        if let Some(handle) = handle {
            let mut state = handle.inner.write().await;
            if matches!(state.state, KeyState::Disabled { .. }) {
                state.state = KeyState::Active;
                state.fail_count = 0;
            }
        }
    }

    /// 把一个 key 永久标记为 `Expired`（健康探测连续 401 确诊，即 key 已
    /// 失效/过期）。key 存在且此前不是 `Expired` 时返回 `true`。
    ///
    /// 与 `disable_key` 不同：不设 `ready_at`、`cool_down_task` 永不恢复它、
    /// 健康探测也不再扫它——过期 key 没有"等一会儿可能就活"这回事。用户
    /// 应从 `config.toml` 删除对应 key；运行时若误标，可通过 admin API 移除
    /// 再 `add_key` 加回（`add_key` 对不存在的 key 才会新建 Active 句柄，
    /// 故需先 `remove_key`）。
    pub async fn mark_expired(&self, key_str: &str) -> bool {
        let handle = {
            let read_guard = self.inner.read().await;
            match read_guard.get(key_str) {
                Some(h) => h.clone(),
                None => return false,
            }
        };
        {
            let mut guard = handle.inner.write().await;
            if matches!(guard.state, KeyState::Expired) {
                return false;
            }
            guard.state = KeyState::Expired;
        }
        let _ = self.pub_notifier.send(handle);
        // Expired 是引导用户行动的运维信号，立刻刷 gauge 而不等下个扫描周期。
        self.refresh_readiness().await;
        true
    }

    pub(crate) async fn in_flight_total(&self) -> u64 {
        self.inner
            .read()
            .await
            .values()
            .map(|h| h.in_flight() as u64)
            .sum()
    }

    /// 显式更新配置的密钥清单时，以配置为准。保留未删除密钥的所有状态。
    pub(crate) async fn reconcile(&self, keys: &[String]) {
        let wanted: std::collections::HashSet<_> = keys.iter().collect();
        let mut pool = self.inner.write().await;
        pool.retain(|key, handle| {
            let keep = wanted.contains(key);
            if !keep {
                handle.revoked.send_replace(true);
            }
            keep
        });
        if let Some(q) = &self.quotas {
            q.lock().unwrap().bind(&self.config, keys);
        }
        for key in keys {
            pool.entry(key.clone())
                .or_insert_with(|| make_handle(&self.config, key));
        }
        drop(pool);
        self.refresh_readiness().await;
    }

    /// 返回 (active, cooling, disabled, expired)。
    pub async fn count_states(&self) -> (i64, i64, i64, i64) {
        let handles: Vec<KeyStateHandle> = {
            let read_guard = self.inner.read().await;
            read_guard.values().cloned().collect()
        };
        let mut active = 0i64;
        let mut cooling = 0i64;
        let mut disabled = 0i64;
        let mut expired = 0i64;
        for handle in handles {
            let guard = handle.inner.read().await;
            match guard.state {
                KeyState::Active => active += 1,
                KeyState::Cooling { .. } => cooling += 1,
                KeyState::Disabled { .. } => disabled += 1,
                KeyState::Expired => expired += 1,
            }
        }
        (active, cooling, disabled, expired)
    }

    pub async fn refresh_readiness(&self) {
        let (a, ..) = self.count_states().await;
        // S6：同步刷新 `/health` 用的活跃 key 缓存，使 0-Active 时 `/health`
        // 回 503、LB 摘流。未挂载（单测）则跳过。
        if let Some(cache) = &self.active_keys_cached {
            cache.store(a, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// 迟到的成功不覆盖并发请求更新过的冷却、禁用或过期状态。
    pub async fn mark_good(&self, key_str: &str) {
        let handle = self.inner.read().await.get(key_str).cloned();
        if let Some(handle) = handle {
            let mut state = handle.inner.write().await;
            if !matches!(state.state, KeyState::Active) {
                return;
            }
            state.fail_count = 0;
            state.weight = 1;
            state.last_success = Some(Instant::now());
        }
    }

    /// 将 key 标记为坏（收到 429/403）并进入冷却。
    ///
    /// 上游明确要求的等待时间独立于本地冷却上限。
    /// 若该 key 已在 Cooling，只有当新的 `ready_at` 会**延长**既有冷却时
    /// 才应用它 —— 绝不缩短。并发的 429 带着长 Retry-After，可能在数秒后
    /// 紧接着又来一个带更短（或没有）Retry-After；没有这条取最大值规则，
    /// 后到的调用会用更短的值覆盖既有的长冷却，违背上游的退避请求。非
    /// Cooling 的先前状态（Active / Disabled）则照旧无条件覆盖。
    pub async fn mark_bad(&self, key_str: &str, retry_after: Option<u64>) {
        let read_guard = self.inner.read().await;
        if let Some(handle) = read_guard.get(key_str) {
            let handle = handle.clone();
            drop(read_guard);
            let base = self.config.cooldown.base_seconds;
            let max = self.config.cooldown.max_seconds;
            let delay = retry_after.unwrap_or(base.min(max));
            if delay > max {
                warn!(delay, max, "上游等待时间超过本地冷却上限，按上游要求等待");
            }
            let now = Instant::now();
            let new_ready_at = now
                .checked_add(Duration::from_secs(delay))
                .unwrap_or_else(|| {
                    warn!(
                        delay,
                        "冷却时间超出时钟范围，将密钥隔离 100 年，请检查上游响应"
                    );
                    now + Duration::from_secs(100 * 365 * 86400)
                });
            // 「永不缩短」的读-比较-写必须落在**同一把写锁**内：此前先读锁读
            // 旧 ready_at、放锁、再写锁写入，两个并发 mark_bad（429 带长
            // Retry-After 与 403 无 Retry-After 竞争）都可能读到同一个旧值，
            // 较短冷却被后写、违背"绝不缩短"不变式。
            let applied_delay = {
                let mut guard = handle.inner.write().await;
                if matches!(guard.state, KeyState::Expired) {
                    return;
                }
                let prev_ready_at = match guard.state {
                    KeyState::Cooling { ready_at } => Some(ready_at),
                    _ => None,
                };
                let ready_at = match prev_ready_at {
                    Some(prev) if prev > new_ready_at => prev,
                    _ => new_ready_at,
                };
                let applied_delay = ready_at
                    .checked_duration_since(Instant::now())
                    .map(|d| d.as_secs())
                    .filter(|&s| s > 0)
                    .unwrap_or(delay);
                // `filter(s > 0)` 守住亚秒边界：当我们保留了更长的 `prev`
                // ready_at 但只剩几百毫秒时，原始 `as_secs()` 会截断为 0，日志会
                // 误读成"冷却 0 秒"。回退到新的 `delay` 让日志反映一个正的冷却预算。
                guard.state = KeyState::Cooling { ready_at };
                let w = guard.weight as i32;
                let nw = w - w.max(1) / 2;
                guard.weight = if nw > 0 { nw as u32 } else { 1 };
                guard.fail_count += 1;
                applied_delay
            };
            warn!(
                key = %mask_key(key_str),
                delay = applied_delay,
                "将 key 标记为坏，冷却 {} 秒",
                applied_delay
            );
            let _ = self.pub_notifier.send(handle);
        }
        // gauge 刷新推迟到 cool_down_task（参见 mark_failure 的说明）。
    }

    /// 检查单钥及共享额度，成功后扣除一个令牌。
    pub async fn try_consume_token_for_key(&self, key_str: &str, timeout_ms: u64) -> bool {
        let handle = {
            let read_guard = self.inner.read().await;
            read_guard.get(key_str).cloned()
        };
        match handle {
            Some(h) => h
                .try_consume_for(timeout_ms, self.quotas.as_ref())
                .await
                .is_ok(),
            None => false,
        }
    }

    /// 在运行时向池中注入一个 key。key 是新加入的返回 `true`，已存在则
    /// 返回 `false`（其既有句柄保持不动）。新 key 起始为 `Active` 且桶是满的，
    /// 立即可以被 `acquire()` 选中。
    pub async fn add_key(&self, key_str: String) -> bool {
        if key_str.len() < 8 || key_str.trim().is_empty() {
            warn!(key = %mask_key(&key_str), "拒绝添加 key：过短或为空");
            return false;
        }
        if looks_like_placeholder_key(&key_str) {
            warn!(key = %mask_key(&key_str), "拒绝添加 key：疑似 placeholder/fake");
            return false;
        }
        let mut write_guard = self.inner.write().await;
        if write_guard.contains_key(&key_str) {
            return false;
        }
        let handle = make_handle(&self.config, &key_str);
        write_guard.insert(key_str.clone(), handle);
        info!(key = %mask_key(&key_str), "运行时向池中添加 key");
        drop(write_guard);
        self.refresh_readiness().await;
        true
    }

    /// 一次性持有写锁批量添加 keys，然后只刷新一次就绪状态。这是 admin
    /// POST `/admin/keys` 路径 —— 调用方可能一次粘贴成百上千个 key，而走
    /// 每次 `add_key`（每次都要获取写锁并跑一次 O(N) 状态扫描）会让它退化
    /// 成 O(N²) 的锁抖动，卡住代理的热路径。这里我们只持一次写锁做完所有
    /// 插入。
    ///
    /// 返回 `(added, already_present, invalid)`，这样 admin 调用方可以汇报
    /// 每个 key 的处置结果而无需再扫一遍池。`invalid` 存放过短或为空的 key
    /// （即 `add_key` 应用的同样门槛判定为无效的那些）。
    pub async fn add_keys_batch(
        &self,
        keys: Vec<String>,
    ) -> (Vec<String>, Vec<String>, Vec<String>) {
        let mut added = Vec::new();
        let mut already_present = Vec::new();
        let mut invalid = Vec::new();
        // 第一遍：在无锁状态下分区 —— 长度/空判都是纯计算，不碰共享状态。
        // 这样写锁只在 HashMap 插入时持有。
        let mut to_insert: Vec<String> = Vec::new();
        for k in keys {
            if k.len() < 8 || k.trim().is_empty() || looks_like_placeholder_key(&k) {
                invalid.push(k);
                continue;
            }
            to_insert.push(k);
        }
        if !to_insert.is_empty() {
            let mut write_guard = self.inner.write().await;
            for k in to_insert {
                if write_guard.contains_key(&k) {
                    already_present.push(k);
                } else {
                    let handle = make_handle(&self.config, &k);
                    write_guard.insert(k.clone(), handle);
                    info!(key = %mask_key(&k), "运行时向池中添加 key");
                    added.push(k);
                }
            }
            drop(write_guard);
            // 整批只刷新一次 —— 不论批量多大都很便宜。
            self.refresh_readiness().await;
        }
        (added, already_present, invalid)
    }

    /// 在运行时从池中移除一个 key。key 存在（并被移除）返回 `true`，否则
    /// 返回 `false`。持有该 key 的在途请求会继续完成；`acquire()` 只是再也不会
    /// 选中它。
    pub async fn remove_key(&self, key_str: &str) -> bool {
        let mut write_guard = self.inner.write().await;
        let Some(handle) = write_guard.remove(key_str) else {
            return false;
        };
        handle.revoked.send_replace(true);
        drop(write_guard);
        info!(key = %mask_key(key_str), "运行时从池中移除 key");
        self.refresh_readiness().await;
        true
    }

    /// 为 admin `/admin/keys` 端点 / 可观测性快照所有 key 的当前状态。
    /// `Instant` 字段以人类友好的派生值呈现（状态名、距就绪秒数、距上次
    /// 成功秒数），因为 `Instant` 无法序列化。
    pub async fn snapshot(&self) -> Vec<serde_json::Value> {
        let handles: Vec<(String, KeyStateHandle)> = {
            let read_guard = self.inner.read().await;
            read_guard
                .iter()
                .map(|(k, h)| (k.clone(), h.clone()))
                .collect()
        };
        let now = Instant::now();
        let mut out = Vec::with_capacity(handles.len());
        for (key_str, handle) in handles {
            let guard = handle.inner.read().await;
            let (state_name, ready_in_secs) = match guard.state {
                KeyState::Active => ("active".to_string(), None),
                KeyState::Cooling { ready_at } => (
                    "cooling".to_string(),
                    Some(ready_at.saturating_duration_since(now).as_secs_f64().ceil() as u64),
                ),
                KeyState::Disabled { ready_at } => (
                    "disabled".to_string(),
                    Some(ready_at.saturating_duration_since(now).as_secs_f64().ceil() as u64),
                ),
                KeyState::Expired => ("expired".to_string(), None),
            };
            let last_success_secs = guard.last_success.map(|t| {
                // `Instant` 没有墙上时钟；用"距今已过多久"作为替代呈现。
                now.saturating_duration_since(t).as_secs()
            });
            out.push(serde_json::json!({
                "key": mask_key(&key_str),
                "state": state_name,
                "ready_in_secs": ready_in_secs,
                "weight": guard.weight,
                "fail_count": guard.fail_count,
                "in_flight": handle.in_flight.load(std::sync::atomic::Ordering::Relaxed),
                "available_tokens": guard.bucket.available_tokens().await,
                "last_success_secs_ago": last_success_secs,
            "attempts":guard.attempts,"rate_limited":guard.limited,
            }));
        }
        out
    }

    /// 把冷却中的 key 在到期时重新转回 active 的后台任务。`stop` 是一个
    /// 用于优雅停机信号的 Notify。
    ///
    /// 扫描周期取 `cooldown.scan_interval_seconds`（默认 5s），使其与
    /// `health_check.interval_seconds`（默认 30s）解耦——冷却的 ready_at 已过
    /// 后最多多这一个扫描周期才被发现，独立于健康检查周期。该值为 0 时回退到
    /// 旧行为：用 `health_check.interval_seconds` 作扫描周期。
    pub async fn cool_down_task(self: Arc<Self>, stop: Arc<tokio::sync::Notify>) {
        let scan_secs = if self.config.cooldown.scan_interval_seconds > 0 {
            self.config.cooldown.scan_interval_seconds
        } else {
            self.config.health_check.interval_seconds
        };
        let mut interval = tokio::time::interval(Duration::from_secs(scan_secs));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                _ = stop.notified() => {
                    info!("冷却任务停止");
                    break;
                }
            }
            let now = Instant::now();
            // 先快照句柄，避免在多个内部锁 await 期间一直持有外层读锁。
            let handles: Vec<(String, KeyStateHandle)> = {
                let read_guard = self.inner.read().await;
                read_guard
                    .iter()
                    .map(|(k, h)| (k.clone(), h.clone()))
                    .collect()
            };
            let mut to_update = Vec::new();
            for (key_str, handle) in handles {
                let expired = {
                    let guard = handle.inner.read().await;
                    match guard.state {
                        KeyState::Cooling { ready_at } if now >= ready_at => true,
                        KeyState::Disabled { ready_at } if now >= ready_at => true,
                        _ => false,
                    }
                };
                if expired {
                    to_update.push((key_str, handle));
                }
            }
            for (key_str, handle) in to_update {
                // S5 重检：在写锁内再次校验 state 是否仍是 Cooling/Disabled
                // 且 ready_at 已过；否则并发的 mark_bad 已把 ready_at 推远，本次激活
                // 应保持现状，不做无效重置。
                let was_disabled = {
                    let mut guard = handle.inner.write().await;
                    let now = Instant::now();
                    match guard.state {
                        KeyState::Cooling { ready_at } if now >= ready_at => {
                            guard.state = KeyState::Active;
                            guard.weight = 1;
                            guard.fail_count = 0;
                            true
                        }
                        KeyState::Disabled { ready_at } if now >= ready_at => {
                            guard.state = KeyState::Active;
                            guard.weight = 1;
                            guard.fail_count = 0;
                            true
                        }
                        _ => false, // state 已被并发改动（被 mark_bad 推 forward 或 mark_good 恢复），
                                   // 保持现状，不动。
                    }
                };
                if was_disabled {
                    info!(key = %mask_key(&key_str), "冷却到期重新激活被禁用的 key（探测可能正在失败）");
                } else {
                    info!(key = %mask_key(&key_str), "冷却结束，重新激活该 key（无探测）");
                }
            }
            self.refresh_readiness().await;
        }
    }

    /// 冷却到期重新激活：把一个 Cooling/Disabled 的 key 转回 `Active`，
    /// 重置打分/权重/失败计数，并**清掉过期的熔断计数**。由 `cool_down_task`
    /// 在某个 key 的 `ready_at` 已到（无探测）时调用。返回该 key 此前是否为
    /// Disabled（仅用于日志）。
    ///
    /// **S5 重检**：`cool_down_task` 在读锁下快照"now >= ready_at"后**释放**
    /// 读锁、再去取每个 key 的写锁。在释放到取写锁之间，一个在途请求可能
    /// `mark_bad(K, Some(long_retry_after))` 把 K 的 ready_at 推得更远（按
    /// "永不缩短"规则）。若不重检，机械驱动的 reactivate 会无条件置 Active、
    /// 清计数，使 K 在仍应 honoring Retry-After 时被激活，刚被限流的请求立刻
    /// 再打回同 key、再 429。这里在写锁内再校验一次 state 仍是 Cooling/Disabled
    /// **且** ready_at 已过；否则什么都不做，把该 key 留在它的冷却里。
    pub(crate) async fn reactivate_after_cooldown(&self, handle: &KeyStateHandle) -> bool {
        let mut guard = handle.inner.write().await;
        let now = Instant::now();
        match guard.state {
            KeyState::Cooling { ready_at } if now >= ready_at => {}
            KeyState::Disabled { ready_at } if now >= ready_at => {}
            // 状态已被并发改动：已被提前恢复（health 探测 mark_good）、或
            // ready_at 被并发 mark_bad 推远。保持现状，不动。
            _ => return matches!(guard.state, KeyState::Disabled { .. }),
        }
        let was_disabled = matches!(guard.state, KeyState::Disabled { .. });
        guard.state = KeyState::Active;
        guard.weight = 1;
        guard.fail_count = 0;
        was_disabled
    }
}

#[cfg(test)]
mod tests;
