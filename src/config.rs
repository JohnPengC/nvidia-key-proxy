use dotenvy::dotenv;
use serde::Deserialize;
use std::fmt;
use std::fs;
use std::net::SocketAddr;
use tracing::{info, warn};

use crate::key_pool::mask_key;

fn host_of_url(url: &reqwest::Url) -> &str {
    url.host_str().unwrap_or_default().trim_matches(['[', ']'])
}

#[derive(Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub timeout: Timeout,
    #[serde(default)]
    pub max_concurrency_per_key: u32,
    #[serde(default)]
    pub max_concurrency: u32,

    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
    #[serde(default = "default_base_url")]
    pub base_url: String,
    #[serde(default)]
    pub keys: Vec<String>,
    #[serde(default)]
    pub rate_limiter: RateLimiterConfig,
    #[serde(default)]
    pub cooldown: CooldownConfig,
    #[serde(default)]
    pub health_check: HealthCheckConfig,
    #[serde(default)]
    pub observability: ObservabilityConfig,
    /// 代理路由（`/v1/*`）单请求 body 的硬上限（字节）。超出即 413，
    /// 在缓冲前拒绝，防内存撑爆。默认 32 MiB——足以覆盖带多张 base64
    /// 图片的 chat 请求。可通过 `NVIDIA_REQUEST_BODY_MAX_BYTES` 覆盖。
    #[serde(default = "default_request_body_max_bytes")]
    pub request_body_max_bytes: u64,
    /// 重试/上游错误策略（指数退避、禁用 key 的阈值）。
    #[serde(default)]
    pub retry: RetryConfig,
    /// 允许 `base_url` 指向 loopback / localhost 地址。默认关闭，
    /// 因为生产环境绝不应以 example.com/localhost 为目标；但开启它
    /// 在开发 / 集成测试时把代理指向本地 NVIDIA 兼容 mock 很方便。
    #[serde(default)]
    pub allow_local_base_url: bool,
    /// 代理自身的前门鉴权。池里的 NVIDIA 配额对任何能访问
    /// `listen_addr` 的人都开放；启用此项后，客户端必须在 `/v1/*`
    /// 请求上出示 `Authorization: Bearer <bearer_token>`。默认关闭以
    /// 保留现有客户端依赖的“任意 api_key 都能用”的行为。`/health` 始终豁免。
    #[serde(default)]
    pub auth: AuthConfig,
    /// 向流式 chat 请求注入 `stream_options.include_usage: true`，
    /// 使上游在流结束时返回 token 用量。NVIDIA/OpenAI 仅在该 flag 置位时
    /// 才发送 usage；否则在（常见的）流式场景下代理的 token 指标恒为 0。
    /// 默认 true；通过 `inject_stream_usage = false` 或
    /// `NVIDIA_INJECT_STREAM_USAGE=false` 关闭。
    #[serde(default = "default_inject_stream_usage")]
    pub inject_stream_usage: bool,

    /// 上游连接池空闲超时（秒）。默认 90。
    /// 可通过 NVIDIA_UPSTREAM_POOL_IDLE_TIMEOUT_SECS 覆盖。
    #[serde(default = "default_upstream_pool_idle_timeout_secs")]
    pub upstream_pool_idle_timeout_secs: u64,

    /// 重试抖动（毫秒）。叠加到指数退避之上。默认 100。
    /// 可通过 NVIDIA_RETRY_JITTER_MS 覆盖。
    #[serde(default = "default_retry_jitter_ms")]
    pub retry_jitter_ms: u64,

    /// 仅连续连接失败计入全局熔断。模型超时与流中断不影响其他请求。
    #[serde(default = "default_network_breaker_threshold")]
    pub network_breaker_threshold: u64,

    /// 全局网络熔断的滚动窗口（秒）。每次网络错误都刷新截止时间；窗口到期自动
    /// 过期（无探测），下一次真实请求重新尝试上游。默认 30。
    /// 可通过 NVIDIA_NETWORK_BREAKER_WINDOW_SECONDS 覆盖。
    #[serde(default = "default_network_breaker_window_secs")]
    pub network_breaker_window_secs: u64,
}
fn default_listen_addr() -> String {
    "127.0.0.1:8888".to_string()
}

fn default_base_url() -> String {
    "https://integrate.api.nvidia.com".to_string()
}

/// 代理路由 body 上限默认值的公开封装（供测试脚手架使用）。
pub fn default_request_body_max_bytes() -> u64 {
    32 * 1024 * 1024
}

fn default_inject_stream_usage() -> bool {
    true
}

fn default_upstream_pool_idle_timeout_secs() -> u64 {
    90
}

fn default_retry_jitter_ms() -> u64 {
    100
}

/// 全局网络熔断默认值的公开封装（供测试脚手架使用）。
pub fn default_network_breaker_threshold() -> u64 {
    5
}

pub fn default_network_breaker_window_secs() -> u64 {
    30
}

/// 前门鉴权配置。理由见 `Config::auth`。
#[derive(Debug, Deserialize, PartialEq, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// 仅用于另有访问控制的非回环部署。
    #[serde(default)]
    pub allow_unauthenticated_public: bool,
    /// 要求客户端在代理转发其请求前完成鉴权。为 false 时，请求会被转发
    /// 且不校验 token。
    #[serde(default)]
    pub enabled: bool,
    /// 客户端必须出示的 Bearer token。也可通过
    /// `NVIDIA_AUTH_BEARER_TOKEN` 覆盖。未设置时为空。
    #[serde(default)]
    pub bearer_token: String,
    /// `/admin/*` 管理 API（key 增删 / 状态）所要求的 Bearer token。
    /// 为空（且未设 `NVIDIA_AUTH_ADMIN_TOKEN`）时，admin API 被完全禁用。
    /// 也可通过 `NVIDIA_AUTH_ADMIN_TOKEN` 覆盖。
    #[serde(default)]
    pub admin_token: String,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("listen_addr", &self.listen_addr)
            .field("key_count", &self.keys.len())
            .finish_non_exhaustive()
    }
}
#[derive(Deserialize, PartialEq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct Timeout {
    pub connect_seconds: u64,
    pub response_headers_seconds: u64,
    pub first_content_seconds: u64,
    pub stream_idle_seconds: u64,
    pub request_seconds: u64,
}
impl Default for Timeout {
    fn default() -> Self {
        Self {
            connect_seconds: 10,
            response_headers_seconds: 30,
            first_content_seconds: 60,
            stream_idle_seconds: 90,
            request_seconds: 300,
        }
    }
}
#[derive(Debug, Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct QuotaGroup {
    pub key_indices: Vec<usize>,
    pub qps: f64,
    pub burst: u32,
}

#[derive(Debug, Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct RateLimiterConfig {
    #[serde(default)]
    pub qps_total: f64,
    #[serde(default = "default_burst")]
    pub burst_total: u64,
    #[serde(default)]
    pub groups: std::collections::BTreeMap<String, QuotaGroup>,
    #[serde(default = "default_qps_per_key")]
    pub qps_per_key: f64,
    #[serde(default = "default_burst")]
    pub burst: u64,
    /// 在切换到另一个 key 前，对单个 key 的 token bucket 等待的最长毫秒数
    ///（默认 200）。0 表示立即尝试，令牌不足时可换密钥。
    #[serde(default = "default_token_wait_ms")]
    pub token_wait_ms: u64,
}

fn default_token_wait_ms() -> u64 {
    200
}

fn default_qps_per_key() -> f64 {
    0.65
}

fn default_burst() -> u64 {
    8
}

impl Default for RateLimiterConfig {
    fn default() -> Self {
        Self {
            qps_total: 0.,
            burst_total: default_burst(),
            groups: Default::default(),
            qps_per_key: default_qps_per_key(),
            burst: default_burst(),
            token_wait_ms: default_token_wait_ms(),
        }
    }
}

#[derive(Debug, Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct CooldownConfig {
    #[serde(default = "default_cooldown_base_seconds")]
    pub base_seconds: u64,
    #[serde(default = "default_cooldown_max_seconds")]
    pub max_seconds: u64,
    /// `cool_down_task` 扫描"冷却是否已到期"的独立周期（秒）。
    ///
    /// 此前该任务复用 `health_check.interval_seconds`（默认 30s）作扫描周期，
    /// 这在最坏情况下把一次冷却的恢复延迟整整一个扫描间隔——例如
    /// `base_seconds=60` + 一次刚过 tick 的失败，要等到 *下一个* 30s tick 才
    /// 期发现 `ready_at` 已过，恢复延迟 ≈ 90s。把冷却扫描周期从健康检查周期
    /// 解耦，让冷却恢复延迟可控。0 = 回退到旧行为（用
    /// `health_check.interval_seconds`）。默认 5。可通过
    /// `NVIDIA_COOLDOWN_SCAN_INTERVAL_SECONDS` 覆盖。
    #[serde(default = "default_cooldown_scan_interval_seconds")]
    pub scan_interval_seconds: u64,
}

fn default_cooldown_scan_interval_seconds() -> u64 {
    5
}

fn default_cooldown_base_seconds() -> u64 {
    60
}

fn default_cooldown_max_seconds() -> u64 {
    600
}

impl Default for CooldownConfig {
    fn default() -> Self {
        Self {
            base_seconds: default_cooldown_base_seconds(),
            max_seconds: default_cooldown_max_seconds(),
            scan_interval_seconds: default_cooldown_scan_interval_seconds(),
        }
    }
}

/// 所有上游尝试共用预算，限流时优先保留上游的等待提示。
#[derive(Debug, Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct RetryConfig {
    /// 每个客户端请求的最大重试次数（不含首次尝试）。默认 2。
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    /// 仅首次快速连接失败或 500/502 可额外尝试一次，仍受总预算约束。
    #[serde(default)]
    pub retry_transient: bool,
    /// 指数退避的基本延迟（毫秒）。默认 200。
    #[serde(default = "default_backoff_base_ms")]
    pub backoff_base_ms: u64,
    /// 单次退避睡眠的上限。默认 2000。
    #[serde(default = "default_backoff_max_ms")]
    pub backoff_max_ms: u64,
    /// 连续多少次该 key 的上游 auth/forbidden 失败后，该 key 被禁用
    ///（直到一次健康探测恢复它）。默认 3。
    #[serde(default = "default_auth_fail_threshold")]
    pub auth_fail_threshold: u32,
    /// 单个客户端请求因当前 key 的 token bucket 被饿死而切换到另一个
    /// key 的最大次数。与 `max_retries`（上游重试总预算）解耦，使
    /// key 切换与按 auth 失败重试可独立调参。默认与 `max_retries` 相同。
    #[serde(default = "default_max_key_switches")]
    pub max_key_switches: u32,
}

fn default_max_retries() -> u32 {
    2
}
fn default_backoff_base_ms() -> u64 {
    200
}
fn default_backoff_max_ms() -> u64 {
    2000
}
fn default_auth_fail_threshold() -> u32 {
    3
}
fn default_max_key_switches() -> u32 {
    default_max_retries()
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: default_max_retries(),
            retry_transient: false,
            backoff_base_ms: default_backoff_base_ms(),
            backoff_max_ms: default_backoff_max_ms(),
            auth_fail_threshold: default_auth_fail_threshold(),
            max_key_switches: default_max_key_switches(),
        }
    }
}

#[derive(Debug, Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct HealthCheckConfig {
    #[serde(default = "default_health_check_interval_seconds")]
    pub interval_seconds: u64,
    #[serde(default = "default_health_check_timeout_seconds")]
    pub timeout_seconds: u64,
    #[serde(default = "default_health_check_max_consecutive_failures")]
    pub max_consecutive_failures: usize,
}

fn default_health_check_interval_seconds() -> u64 {
    30
}
fn default_health_check_timeout_seconds() -> u64 {
    5
}
fn default_health_check_max_consecutive_failures() -> usize {
    3
}

impl Default for HealthCheckConfig {
    fn default() -> Self {
        Self {
            interval_seconds: default_health_check_interval_seconds(),
            timeout_seconds: default_health_check_timeout_seconds(),
            max_consecutive_failures: default_health_check_max_consecutive_failures(),
        }
    }
}

#[derive(Debug, Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct ObservabilityConfig {
    #[serde(default = "default_log_level")]
    pub log_level: String,
}

fn default_log_level() -> String {
    "info".to_string()
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            log_level: default_log_level(),
        }
    }
}

impl Config {
    pub fn load() -> Result<Self, Box<dyn std::error::Error>> {
        // 若存在则加载 .env 文件
        let _ = dotenv();

        // 仅未指定路径且默认文件不存在时允许纯环境变量启动。
        let explicit = std::env::var_os("NVIDIA_CONFIG_PATH");
        let path = explicit
            .as_deref()
            .unwrap_or_else(|| std::ffi::OsStr::new("config.toml"));
        let content = match fs::read_to_string(path) {
            Ok(content) => content,
            Err(e) if explicit.is_none() && e.kind() == std::io::ErrorKind::NotFound => {
                String::new()
            }
            Err(e) => return Err(format!("无法读取配置 {path:?}: {e}").into()),
        };
        Self::from_source(&content)
    }

    pub(crate) fn from_source(content: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let mut config: Config = toml::from_str(content).map_err(|e| {
            // TOML errors may contain secrets. Only report location and error class.
            let line = e.span().map_or(1, |span| {
                content.as_bytes()[..span.start.min(content.len())]
                    .iter()
                    .filter(|&&b| b == b'\n')
                    .count()
                    + 1
            });
            let reason = if e.message().starts_with("unknown field") {
                "未知字段，请检查拼写和所属 TOML 表"
            } else {
                "请检查 TOML 语法和字段类型"
            };
            format!("配置解析失败，第 {line} 行。{reason}")
        })?;

        // 从环境变量覆盖（NVIDIA_*）
        Self::apply_env_overrides(&mut config);

        config.validate()?;
        Ok(config)
    }

    /// 在所有 override 都应用之后校验配置值。拦截那些否则会在运行时
    /// 表现为 401/404 失败的 placeholder/fake 值。
    pub fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        let addr = self
            .listen_addr
            .parse::<SocketAddr>()
            .map_err(|_| "listen_addr 必须是 IP:port")?;
        if !addr.ip().is_loopback() && !self.auth.enabled && !self.auth.allow_unauthenticated_public
        {
            return Err("非回环监听须开启 auth.enabled，或显式配置 auth.allow_unauthenticated_public = true".into());
        }
        let url = reqwest::Url::parse(&self.base_url).map_err(|_| "base_url 无效")?;
        let host = host_of_url(&url);
        if !matches!(url.scheme(), "http" | "https")
            || host.is_empty()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("base_url 需要 HTTP(S) 地址，不能含凭据、查询参数或片段".into());
        }
        if url.path().split('/').any(|segment| segment == "v1") {
            return Err("base_url 请勿包含 /v1，代理会自动附加请求路径".into());
        }
        if !self.allow_local_base_url
            && (matches!(host, "localhost" | "example.com")
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback()))
        {
            return Err("base_url points to a placeholder or loopback host".into());
        }

        // 启动前拒绝明显的 fake/test key。日志里出现过 fake***-key /
        // dumm***_key / cursor-dummy-key 导致 401；在这里快速失败可避免
        // 在一个坏掉的 key pool 上静默运行。
        if self.keys.is_empty() {
            return Err(
                "No API keys configured. Set `keys` in config.toml or NVIDIA_KEYS env var.".into(),
            );
        }
        for key in &self.keys {
            if key.chars().any(char::is_whitespace) {
                return Err("API key 不能包含空白字符".into());
            }
            if key.len() < 8 {
                return Err(format!(
                    "API key '{}' is too short (must be at least 8 characters)",
                    mask_key(key)
                )
                .into());
            }
            if crate::key_pool::looks_like_placeholder_key(key) {
                return Err(format!(
                    "API key '{}' looks like a placeholder/fake key; \
                     provide real NVIDIA API keys",
                    mask_key(key)
                )
                .into());
            }
        }

        let t = &self.timeout;
        if [
            t.response_headers_seconds,
            t.first_content_seconds,
            t.stream_idle_seconds,
            t.request_seconds,
            t.connect_seconds,
        ]
        .iter()
        .any(|v| !(1..=86400).contains(v))
        {
            return Err("timeouts must be between 1 and 86400 seconds".into());
        }
        if self.retry.max_retries > 16 || self.retry.max_key_switches > 1024 {
            return Err("Retry budget too large".into());
        }
        if self
            .keys
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
            != self.keys.len()
        {
            return Err("Duplicate keys".into());
        }
        self.validate_auth()?;

        // ── 数值边界（M-tier）──────────────────────────────────────────────
        // 这些都是会让代理在真实流量下"看起来在跑、其实黏死"的静默 misconfig：
        // 把它们从 warn 升为 Err，避免运维以为是别的原因。
        //
        // `cooldown.base_seconds == 0`：`mark_bad(None)` 会立刻 `ready_at = now +
        // 0` → 下一轮 `acquire` 立刻又选它，坏 key 永远不会真正冷却，对端限流/
        // 403 会被无脑循环。允许 0 是把"冷却被禁用"语义悄悄混进来，不值得。
        if self.cooldown.base_seconds == 0 {
            return Err(
                "cooldown.base_seconds must be > 0 (0 makes mark_bad effect a no-op → \
                 bad keys never really cool, retry loop burns the upstream)."
                    .into(),
            );
        }
        if self.cooldown.max_seconds < self.cooldown.base_seconds {
            return Err(format!(
                "cooldown.max_seconds={} must be >= cooldown.base_seconds={}.",
                self.cooldown.max_seconds, self.cooldown.base_seconds
            )
            .into());
        }
        let rate = &self.rate_limiter;
        if !rate.qps_total.is_finite()
            || rate.qps_total < 0.
            || (rate.qps_total > 0. && rate.burst_total == 0)
            || rate.burst_total > u32::MAX.into()
            || rate.burst > u32::MAX.into()
        {
            return Err("Invalid rate_limiter total rate or burst".into());
        }
        let mut grouped = std::collections::HashSet::new();
        if !rate.groups.is_empty()
            && self
                .keys
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
                != self.keys.len()
        {
            return Err("Grouped keys must be unique".into());
        }
        for group in rate.groups.values() {
            if !group.qps.is_finite()
                || group.qps <= 0.
                || group.burst == 0
                || group.key_indices.is_empty()
                || group
                    .key_indices
                    .iter()
                    .any(|&i| i == 0 || i > self.keys.len() || !grouped.insert(i))
            {
                return Err(
                    "Quota groups require positive qps, burst and unique 1-based key_indices"
                        .into(),
                );
            }
        }
        // `rate_limiter.burst == 0` 且 qps>0：桶容量 0 → 任何 `try_consume(1)` 都
        // `Err(NotEnough)`，每请求都走 `consume_with_timeout` 等到超时再返回错误。
        // 唯一合法的"不限流"形态是 `qps_per_key = 0`（见 make_handle）。
        if self.rate_limiter.burst == 0 && self.rate_limiter.qps_per_key > 0.0 {
            return Err(
                "rate_limiter.burst must be > 0 when qps_per_key > 0 (burst=0 starves every \
                 request; set qps_per_key=0 to actually disable rate limiting)."
                    .into(),
            );
        }
        // `qps_per_key` 必须 finite 且有限正数（或 0）。NaN/Inf 在 token 桶的浮点
        // 算术里会让 `store_approx`、`refill_locked` 的 `.min()` / 比较 NaN 假 [],
        // 节流路径退化为永远 Err 或永不补充。
        if !self.rate_limiter.qps_per_key.is_finite() || self.rate_limiter.qps_per_key < 0.0 {
            return Err(format!(
                "rate_limiter.qps_per_key={} must be a finite non-negative number \
                 (NaN/Inf/- breaks token-bucket arithmetic; 0 disables per-key limiting).",
                self.rate_limiter.qps_per_key
            )
            .into());
        }

        // `health_check.interval_seconds == 0`：tokio::time::interval(0) 会在
        // 启动探针任务时 panic；同时 `cooldown.scan_interval_seconds=0` 回退到该
        // 值也会 panic。`timeout_seconds == 0` 让所有探针立刻超时，每个 key 都
        // 会被累积探测失败强制禁用——密钥池自我销毁。两者都必须 fail-fast。
        if self.health_check.interval_seconds == 0 {
            return Err(
                "health_check.interval_seconds must be > 0 (0 panics tokio interval timers)."
                    .into(),
            );
        }
        if self.health_check.timeout_seconds == 0 {
            return Err(
                "health_check.timeout_seconds must be > 0 (0 makes every probe time out, \
                 eventually disabling the entire key pool)."
                    .into(),
            );
        }
        // body 上限 0 会把所有带 body 的 POST 拒成 413。
        if self.request_body_max_bytes == 0 {
            return Err("request_body_max_bytes must be > 0.".into());
        }

        info!("配置校验通过");
        Ok(())
    }

    /// 专门针对鉴权配置的校验，可独立于其它校验单独调用。当前唯一不变式：
    /// 开启前门鉴权（`auth.enabled = true`）时必须配 `bearer_token`，否则任何
    /// 发出 `Authorization: Bearer `（空）或根本没有该头的请求都通过——把一个
    /// 应被锁的代理变成开放。空密钥而鉴权开启是 footgun 不是 feature，故
    /// 阻断启动。`Config::validate` 也会调用它，故 `Config::load` 自动覆盖。
    pub fn validate_auth(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.auth.enabled && self.auth.bearer_token.trim().is_empty() {
            return Err(
                "auth.enabled = true 但 bearer_token 为空。开启前门鉴权必须设置 \
                 auth.bearer_token（或 NVIDIA_AUTH_BEARER_TOKEN）；空 token 会让 \
                 \"Authorization: Bearer \"（空）通过校验，等于把代理开放。"
                    .into(),
            );
        }
        Ok(())
    }

    fn env_parse_into<T: std::str::FromStr>(key: &str, value: &str, target: &mut T) -> bool
    where
        <T as std::str::FromStr>::Err: std::fmt::Debug,
    {
        match value.parse::<T>() {
            Ok(v) => {
                *target = v;
                true
            }
            Err(e) => {
                warn!(
                    env = key,
                    error = ?e,
                    "忽略格式错误的 NVIDIA_* override；使用已配置/默认值",
                );
                false
            }
        }
    }

    fn apply_env_overrides(config: &mut Config) {
        // 已生效 override 名（小写、不含 `NVIDIA_` 前缀）。仅在解析/赋值成功后 push。
        let mut applied: Vec<String> = Vec::new();
        for (key, value) in std::env::vars() {
            if !key.starts_with("NVIDIA_") {
                continue;
            }
            let key = &key["NVIDIA_".len()..];
            let key_lower = key.to_ascii_lowercase();
            // 用本地宏减少噪声：在解析型分支里写 `record!(Self::env_parse_into(...))`
            // 就能"调用 + 命中即记"。字符串赋值型分支直接 `applied.push(key_lower.clone())`。
            macro_rules! record {
                ($ok:expr) => {{
                    let ok = $ok;
                    if ok {
                        applied.push(key_lower.clone());
                    }
                }};
            }
            match key_lower.as_str() {
                "listen_addr" => {
                    // SocketAddr 不是直接存在结构体里（存的是 String），
                    // 所以先 parse 再 stringify；格式错误时告警，让
                    // NVIDIA_LISTEN_ADDR 里的手误足够显眼，而不是一次无操作。
                    match value.parse::<SocketAddr>() {
                        Ok(addr) => {
                            config.listen_addr = addr.to_string();
                            applied.push(key_lower.clone());
                        }
                        Err(e) => warn!(
                            env = key,
                                    error = ?e,
                            "忽略格式错误的 NVIDIA_* override；使用已配置/默认值",
                        ),
                    }
                }
                "base_url" => {
                    config.base_url = value;
                    applied.push(key_lower.clone());
                }
                // keys：逗号分隔的列表
                "keys" => {
                    config.keys = value
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    applied.push(key_lower.clone());
                }
                "rate_limiter_qps_total" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.rate_limiter.qps_total
                )),
                "rate_limiter_burst_total" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.rate_limiter.burst_total
                )),
                "rate_limiter_qps_per_key" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.rate_limiter.qps_per_key
                )),
                "rate_limiter_burst" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.rate_limiter.burst
                )),
                "rate_limiter_token_wait_ms" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.rate_limiter.token_wait_ms
                )),
                "cooldown_base_seconds" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.cooldown.base_seconds
                )),
                "cooldown_max_seconds" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.cooldown.max_seconds
                )),
                "cooldown_scan_interval_seconds" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.cooldown.scan_interval_seconds
                )),
                "health_check_interval_seconds" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.health_check.interval_seconds
                )),
                "health_check_timeout_seconds" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.health_check.timeout_seconds
                )),
                "health_check_max_consecutive_failures" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.health_check.max_consecutive_failures
                )),
                "observability_log_level" => {
                    config.observability.log_level = value;
                    applied.push(key_lower.clone());
                }
                "request_timeout_seconds" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.timeout.request_seconds
                )),
                "retry_max_retries" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.retry.max_retries
                )),
                "retry_transient" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.retry.retry_transient
                )),
                "retry_backoff_base_ms" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.retry.backoff_base_ms
                )),
                "retry_backoff_max_ms" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.retry.backoff_max_ms
                )),
                "retry_auth_fail_threshold" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.retry.auth_fail_threshold
                )),
                "retry_max_key_switches" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.retry.max_key_switches
                )),
                "allow_local_base_url" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.allow_local_base_url
                )),
                "auth_allow_unauthenticated_public" => {
                    record!(Self::env_parse_into(
                        key,
                        &value,
                        &mut config.auth.allow_unauthenticated_public
                    ))
                }
                "auth_enabled" => {
                    record!(Self::env_parse_into(key, &value, &mut config.auth.enabled))
                }
                "auth_bearer_token" => {
                    config.auth.bearer_token = value;
                    applied.push(key_lower.clone());
                }
                "auth_admin_token" => {
                    config.auth.admin_token = value;
                    applied.push(key_lower.clone());
                }
                "inject_stream_usage" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.inject_stream_usage
                )),
                "request_body_max_bytes" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.request_body_max_bytes
                )),
                "upstream_connect_timeout_secs" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.timeout.connect_seconds
                )),
                "upstream_pool_idle_timeout_secs" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.upstream_pool_idle_timeout_secs
                )),
                "retry_jitter_ms" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.retry_jitter_ms
                )),
                "network_breaker_threshold" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.network_breaker_threshold
                )),
                "network_breaker_window_seconds" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.network_breaker_window_secs
                )),
                _ => {}
            }
        }
        if !applied.is_empty() {
            // 稳定排序，使同一环境在不同次启动里输出一致、便于 diff 日志。
            applied.sort();
            info!(applied = ?applied, "已生效的 NVIDIA_* env override");
        }
    }
}

#[cfg(test)]
pub(crate) fn test_defaults() -> Config {
    toml::from_str("").expect("production defaults must deserialize")
}

#[cfg(test)]
mod config_validation_tests {
    use super::*;

    fn base_valid_config() -> Config {
        Config {
            keys: vec!["nvapi-realvalidkey1234567890".to_string()],
            ..test_defaults()
        }
    }

    #[test]
    fn valid_config_passes() {
        let cfg = base_valid_config();
        assert!(cfg.validate().is_ok(), "valid config should pass");
    }

    #[test]
    fn empty_base_url_fails() {
        let mut cfg = base_valid_config();
        cfg.base_url = "".to_string();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn example_com_base_url_fails() {
        let mut cfg = base_valid_config();
        cfg.base_url = "http://example.com".to_string();
        let err = cfg.validate().expect_err("should fail");
        let msg = err.to_string();
        assert!(
            msg.contains("placeholder"),
            "error should mention placeholder: {}",
            msg
        );
    }

    #[test]
    fn localhost_base_url_fails() {
        let mut cfg = base_valid_config();
        cfg.base_url = "http://127.0.0.1:8080".to_string();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn missing_scheme_base_url_fails() {
        let mut cfg = base_valid_config();
        cfg.base_url = "integrate.api.nvidia.com".to_string();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn fake_key_fails() {
        let mut cfg = base_valid_config();
        cfg.keys = vec!["fake-key-1234567890".to_string()];
        let err = cfg.validate().expect_err("should fail");
        assert!(err.to_string().contains("placeholder"));
    }

    #[test]
    fn dummy_key_fails() {
        let mut cfg = base_valid_config();
        cfg.keys = vec!["cursor-dummy-key".to_string()];
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn short_key_fails() {
        let mut cfg = base_valid_config();
        cfg.keys = vec!["nvapi-1".to_string()];
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn empty_keys_fails() {
        let mut cfg = base_valid_config();
        cfg.keys = vec![];
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn cooldown_base_seconds_zero_fails() {
        // base_seconds = 0 让 mark_bad 的 ready_at 立刻到期 → 坏 key 即时复活，
        // 冷却实质禁用。必须 fail-fast。
        let mut cfg = base_valid_config();
        cfg.cooldown.base_seconds = 0;
        assert!(
            cfg.validate().is_err(),
            "cooldown.base_seconds=0 必须被校验拒绝"
        );
    }

    #[test]
    fn cooldown_max_below_base_fails() {
        // max<base 会让上游要求冷却 600s 的请求被夹成几秒，违反退避。
        let mut cfg = base_valid_config();
        cfg.cooldown.base_seconds = 60;
        cfg.cooldown.max_seconds = 10;
        let err = cfg.validate().expect_err("max<base must fail");
        assert!(err.to_string().contains("must be >="));
    }

    #[test]
    fn cooldown_max_eq_base_passes() {
        // 相等合法（上游 Retry-After 与我们的 base 一致）。
        let mut cfg = base_valid_config();
        cfg.cooldown.base_seconds = 60;
        cfg.cooldown.max_seconds = 60;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn rate_limiter_burst_zero_with_positive_qps_fails() {
        // burst=0 + qps>0 → 桶容量 0，每请求都超时。必须失败。
        let mut cfg = base_valid_config();
        cfg.rate_limiter.burst = 0;
        cfg.rate_limiter.qps_per_key = 1.0;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn rate_limiter_burst_zero_with_qps_zero_passes() {
        // qps=0 = 关闭限流（make_handle 将其构造成正无穷补充）；burst 也
        // 不参与算术，故该组合合法。
        let mut cfg = base_valid_config();
        cfg.rate_limiter.qps_per_key = 0.0;
        cfg.rate_limiter.burst = 0;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn rate_limiter_qps_nan_fails() {
        // NaN / Inf 会让 token 桶浮点比较退化；必须失败。
        let mut cfg = base_valid_config();
        cfg.rate_limiter.qps_per_key = f64::NAN;
        assert!(cfg.validate().is_err(), "NaN qps must fail");

        let mut cfg2 = base_valid_config();
        cfg2.rate_limiter.qps_per_key = f64::INFINITY;
        assert!(cfg2.validate().is_err(), "Inf qps must fail");

        let mut cfg3 = base_valid_config();
        cfg3.rate_limiter.qps_per_key = -1.0;
        assert!(cfg3.validate().is_err(), "negative qps must fail");
    }

    // ── M-tier IPv6 loopback host 修复 ───────────────────────────────────

    #[test]
    fn ipv6_loopback_base_url_fails() {
        // 此前的 bug：host_of_url 返回 "[::1]"（带方括号），与 validate 的 "host_lower == "::1""
        // 比对永不命中，IPv6 loopback 的 base_url 被门禁放行。
        let mut cfg = base_valid_config();
        cfg.base_url = "http://[::1]:8080".to_string();
        let err = cfg.validate().expect_err("[::1] loopback must fail");
        assert!(err.to_string().contains("placeholder"), "got: {err}");
    }

    #[test]
    fn host_of_url_strips_ipv6_brackets() {
        let host_of_url = |s: &str| {
            reqwest::Url::parse(s)
                .ok()
                .map(|u| super::host_of_url(&u).to_owned())
        };
        assert_eq!(host_of_url("http://[::1]:8080/v1").as_deref(), Some("::1"));
        assert_eq!(host_of_url("http://[::1]/v1").as_deref(), Some("::1"));
        // 仍能剥 IPv4 + port。
        assert_eq!(
            host_of_url("http://127.0.0.1:8080/v1").as_deref(),
            Some("127.0.0.1")
        );
        assert_eq!(
            host_of_url("https://api.nvidia.com/v1").as_deref(),
            Some("api.nvidia.com")
        );
    }
}
