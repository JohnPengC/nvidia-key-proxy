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

/// 仅用于筛选备用目标。未声明时沿用已有路由行为。
#[derive(Deserialize, PartialEq, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct ModelCapabilities {
    pub tools: Option<bool>,
    pub images: Option<bool>,
    pub audio: Option<bool>,
    pub structured_output: Option<bool>,
    pub streaming: Option<bool>,
}

#[derive(Deserialize, PartialEq, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct SlowModel {
    pub header_seconds: u32,
    pub consecutive: u32,
    pub cooldown_seconds: u32,
}

#[derive(Deserialize, PartialEq, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct ScheduledProbe {
    pub interval_seconds: u32,
    pub models: Vec<String>,
    #[serde(default)]
    pub timeout_seconds: Option<u32>,
}

#[derive(Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct Config {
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
    /// 调度、重试与响应交付前的总时限。单位为秒，0 关闭。
    #[serde(default = "default_request_timeout_seconds")]
    pub request_timeout_seconds: u64,
    /// 重试/上游错误策略（指数退避、禁用 key 的阈值）。
    #[serde(default)]
    pub retry: RetryConfig,
    /// 客户端可见的模型名 → NVIDIA 适用的模型 id。默认为空。
    /// 当 chat-completion 请求携带的 `model` 命中这里的某个 key 时，
    /// 代理会在转发前把该字段改写为映射值；未命中的名字原样转发。
    #[serde(default)]
    pub model_aliases: std::collections::HashMap<String, String>,
    /// 只接受最终上游 ID，顺序尝试，不递归展开。
    #[serde(default)]
    pub model_fallbacks: std::collections::HashMap<String, Vec<String>>,
    #[serde(default)]
    pub model_capabilities: std::collections::HashMap<String, ModelCapabilities>,
    /// 只在有备用目标和重试预算时限制等待上游响应头的时长。
    #[serde(default)]
    pub model_fallback_timeout_seconds: u64,
    #[serde(default)]
    pub model_header_timeout_seconds: std::collections::HashMap<String, u64>,
    #[serde(default)]
    pub alias_fallback_timeout_seconds: std::collections::HashMap<String, u64>,
    pub slow_model: Option<SlowModel>,
    pub scheduled_probe: Option<ScheduledProbe>,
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
    /// 当上游返回 2xx 非 SSE 响应体且其 `choices` 数组为空（`choices: []`）时，
    /// 合成一个占位的 `choices` 条目。cc-switch 的非流式转换器
    /// `openai_to_anthropic` 遇到空 `choices` 会硬报错（"格式转换错误:
    /// Empty choices array" → 向 Claude Code 返回 422）；这种情况常见于
    /// context compaction（`stream:false`）——模型未产生 token 但仍返回了
    /// `usage`。与其依赖 cc-switch 打补丁，代理直接把该响应体原地改写为
    /// 合法的单选择响应（空 assistant message、`finish_reason: stop`，
    /// 保留 `id`/`model`/`usage`），从而让 cc-switch 成功。
    ///
    /// 仅影响非流式、非 SSE 的成功分支——而且在判定时只缓冲有界的前
    /// ≤64 KiB 前缀，因此大型流式补全仍保持零拷贝透传。默认 true；通过
    /// `synthesize_empty_choices = false` 或
    /// `NVIDIA_SYNTHESIZE_EMPTY_CHOICES=false` 关闭。
    #[serde(default = "default_synthesize_empty_choices")]
    pub synthesize_empty_choices: bool,
    /// 当 NVIDIA 返回一个“空壳” 2xx —— 形如
    /// `{"choices":[], "id":"", "usage":null, ...}`、每个字段都为
    /// null/空的响应体——时，用一个降低后的 `max_tokens` 重试一次。
    /// 这是 build.integrate 上 GLM 类模型的静默软失败（没有真正跑过
    /// 推理——所以是 `usage:null`，而合法的 compaction 空 choices 响应体
    /// 的 `usage` 仍会存在）。一条 198 条消息的 `/compact` 带
    /// `max_tokens=64000` 常常踩中：NVIDIA 把整条请求丢进一个空壳，
    /// 而不是截断 `max_tokens`。重试时把同一请求体的 `max_tokens` 钳到
    /// `empty_shell_retry_max_tokens`（默认 8192），通常能让推理真正跑起来。
    /// 默认 true；通过 `retry_on_empty_shell = false` 或
    /// `NVIDIA_RETRY_ON_EMPTY_SHELL=false` 关闭。
    #[serde(default = "default_retry_on_empty_shell")]
    pub retry_on_empty_shell: bool,
    /// 在空壳软失败后重试时使用的 `max_tokens` 值。
    /// 只影响那一次重试；原始请求会先原样转发。8192 对 build.integrate 上的
    /// GLM 系模型是保守取值。可通过 `empty_shell_retry_max_tokens` 配置项
    /// 或 `NVIDIA_EMPTY_SHELL_RETRY_MAX_TOKENS` 环境变量覆盖。
    #[serde(default = "default_empty_shell_retry_max_tokens")]
    pub empty_shell_retry_max_tokens: u64,
    /// 在重试空壳失败前，对 /v1/models 做一次轻量健康探测，
    /// 避免向已退化的上游重试。默认 true。可通过
    /// `NVIDIA_EMPTY_SHELL_PROBE_BEFORE_RETRY` 覆盖。
    #[serde(default = "default_empty_shell_probe_before_retry")]
    pub empty_shell_probe_before_retry: bool,
    /// 熔断阈值。某个 key/model 上连续 N 次空壳或 504 响应后，
    /// 该 key 被冷却 cooldown.base_seconds。0 = 禁用。默认 3。
    /// 可通过 `NVIDIA_CIRCUIT_BREAKER_THRESHOLD` 覆盖。
    #[serde(default = "default_circuit_breaker_threshold")]
    pub circuit_breaker_threshold: u32,

    /// 熔断器是否按 (key, model) 维度而非按 key 全局统计失败。
    /// 默认 true。可通过 `NVIDIA_CIRCUIT_BREAKER_PER_MODEL` 覆盖。
    #[serde(default = "default_circuit_breaker_per_model")]
    pub circuit_breaker_per_model: bool,

    /// 在 503 Service Unavailable（NVIDIA Worker 本地请求上限到达）时重试。
    /// 启用后，503 响应会触发一次指数退避地重试另一个 key
    ///（使用与 401 重试相同的重试预算）。默认 true。
    /// 可通过 `NVIDIA_RETRY_ON_503` 覆盖。
    #[serde(default = "default_retry_on_503")]
    pub retry_on_503: bool,

    /// 在重试 503 失败前，对 /v1/models 做一次轻量健康探测，
    /// 避免向已退化的上游重试。默认 true。
    /// 可通过 `NVIDIA_PROBE_BEFORE_503_RETRY` 覆盖。
    #[serde(default = "default_probe_before_503_retry")]
    pub probe_before_503_retry: bool,

    /// 在 500 Internal Server Error 时重试。NVIDIA/GLM 类模型会间歇性
    /// 返回 `{"message":"Failed to generate
    /// completions","type":"Internal Server Error","code":500}` —— 一次
    /// 瞬态的单请求 worker 失败（同样的 prompt 几秒后换个 key 就能成功）。
    /// 启用后，500 响应会触发一次重试另一个 key，使用与 401/503 相同的
    /// 重试预算。默认 true。可通过 `NVIDIA_RETRY_ON_500` 覆盖。
    #[serde(default = "default_retry_on_500")]
    pub retry_on_500: bool,

    /// 空壳软失败的重试次数。2 = 原始 + 两次重试。
    /// 0 = 不重试（回退为 502）。默认 2。
    /// 可通过 `NVIDIA_EMPTY_SHELL_RETRY_ATTEMPTS` 覆盖。
    #[serde(default = "default_empty_shell_retry_attempts")]
    pub empty_shell_retry_attempts: u32,

    /// 空壳重试之间指数退避的基本延迟（毫秒）。默认 500。
    /// 可通过 `NVIDIA_EMPTY_SHELL_RETRY_BACKOFF_BASE_MS` 覆盖。
    #[serde(default = "default_empty_shell_retry_backoff_base_ms")]
    pub empty_shell_retry_backoff_base_ms: u64,

    /// 单次空壳重试退避睡眠的上限（毫秒）。默认 5000。
    /// 可通过 `NVIDIA_EMPTY_SHELL_RETRY_BACKOFF_MAX_MS` 覆盖。
    #[serde(default = "default_empty_shell_retry_backoff_max_ms")]
    pub empty_shell_retry_backoff_max_ms: u64,

    /// 按模型在首次尝试前进行 max_tokens 预钳制的上限。
    /// 当请求命中的模型在此 map 中且 max_tokens 大于等于该上限时，
    /// 代理会在第一次上游调用前就把它钳下去，从而降低已知问题模型的
    /// 空壳出现率。默认包含 z-ai/glm-5.2 → 8192。
    /// 可通过 `NVIDIA_EMPTY_SHELL_PRE_CLAMP_MAX_TOKENS`（JSON map）覆盖。
    #[serde(default = "default_empty_shell_pre_clamp_max_tokens")]
    pub empty_shell_pre_clamp_max_tokens: std::collections::HashMap<String, u64>,

    /// 当 estimated prompt 超过此阈值时，空壳软失败不再用钳后的
    /// max_tokens 重试。failure.log 显示超长上下文（est_prompt_tokens
    /// 107k+）上的钳制重试恢复率为 0%（49/49 重新空壳）：那里的空壳
    /// 并非由输出预算过大引起，而是 `prompt + 任意 max_tokens` 超过了模型
    /// 的上下文窗口，因此缩小 max_tokens 无济于事。超过此阈值时代理跳过
    /// 重试往返，直接以 `empty_shell_no_retry_prompt_too_large` 为原因
    /// 返回 502，避免浪费上游调用。0 禁用此旁路（始终按既有策略重试）。
    /// 默认 90000（远低于 failure.log 中 107k 的空壳下限）。
    /// 可通过 `NVIDIA_EMPTY_SHELL_NO_RETRY_PROMPT_TOKENS` 覆盖。
    #[serde(default = "default_empty_shell_no_retry_prompt_tokens")]
    pub empty_shell_no_retry_prompt_tokens: u64,

    /// 对请求 estimated prompt tokens 的**全局回退**硬上限：非流式或流式
    /// chat-completions 请求，若其估算 prompt 大小大于等于此上限，则
    /// 在最前面就被 HTTP 413 拒绝（不发起上游调用），要求客户端自行压缩
    /// 其上下文。代理拒绝，而不是浪费一次上游往返和一个 key slot 在一个
    /// 注定不可能成功的请求上。Auto-compact 是客户端的职责（Claude Code
    /// 自己持有它的对话历史）；我们给出清晰的 413，而不是悄悄改写客户端的
    /// messages。
    ///
    /// **按模型覆盖**：`request_max_prompt_tokens_per_model` 命中的模型以其
    /// 值替代本全局值（map 中值 0 = 该模型显式不限）。仅当请求的模型不在
    /// map 中时本全局值才生效。
    ///
    /// **默认 0 = 不限制**（2026-10-10 起，与 per-model map 一起引入）。
    /// 历史：曾经是 90000（= `empty_shell_no_retry_prompt_tokens`，刻意相等、
    /// 软硬之间无灰带——两轮 failure.log 实测把 [90k,95k) "打一发就过" 灰带的
    /// 恢复率测成 0%，故折叠），后按 kimi-k3 256K 窗口抬到 220000。2026-10-04
    /// 它把 glm-5.3-flash（实测窗口 ≥324k 真实 token）在 est 220k 处连拒 28 次
    /// ——est/real 比随会话构成漂移（中文+代码实测 ≈1.47），全局值对部分模型
    /// 必然失配。若为 glm-5.2（~128k 窗口、90k-era 空壳的全部实测来源）单独
    /// 配置上限，用 per-model 条目，别回抬全局值。两轮实测记录：
    ///(1) 上限 120000 时 77 个空壳的 est 全在 [98288,109231]——从不触发，
    ///     每个注定失败的 /compact 都表现为 502 被 client 重试 ~10 分钟。
    ///(2) 上限 95000（[90k,95k) 灰带）时 32 个空壳的 est 全在
    ///     [92488,93445]——32/32 空壳、0% 恢复。
    /// 若日后用更准确的估算器取代，可重新评估灰带。
    /// 可通过 `NVIDIA_REQUEST_MAX_PROMPT_TOKENS` 覆盖。
    #[serde(default = "default_request_max_prompt_tokens")]
    pub request_max_prompt_tokens: u64,

    /// **按模型**的估算 prompt token 硬上限（413 入口拒绝）。命中 map 的模型
    /// 以其值替代全局 `request_max_prompt_tokens`；未命中的模型回退到全局值。
    ///
    /// 语义（2026-10-10 起）：**默认不做任何限制**——`request_max_prompt_tokens`
    /// 默认 0（不限），本 map 默认空；只有运营者显式为某模型配置了上限，该模型
    /// 才会被 413 守卫拦。这修掉了 2026-10-04 的误杀事故：全局 220k 是按
    /// kimi-k3 256K 窗口调的，却把 glm-5.3-flash（实测吃下真实 324k token 的
    /// 请求、est/real≈1.47）在 est 220k 处拒了 28 次。每个模型的真实窗口
    /// 不同、estimator 的 est/real 比也随语言/代码构成漂移，一个全局值注定
    /// 对某些模型过紧、对某些过松——把决定权交给 per-model 配置。
    ///
    /// map 的 key 可以是客户端可见的别名**源**名（重映射前）或 NVIDIA 实际
    /// 收到的**目标**名（重映射后），两者都会被查找（与
    /// `concurrency_limit_per_model` 相同的双向查找）。值 0 表示"该模型显式
    /// 不限制"，可用来对全局默认（若配了非零）开例外。
    ///
    /// 可通过 `NVIDIA_REQUEST_MAX_PROMPT_TOKENS_PER_MODEL`（JSON map）覆盖。
    #[serde(default)]
    pub request_max_prompt_tokens_per_model: std::collections::HashMap<String, u64>,

    // ==================== 多模态 prompt-token 估算 ====================
    /// 在估算多模态请求的 prompt 大小时，给每个 `{type:"image_url",…}` 块
    /// 赋予的粗略单 part token 成本，无论该 URL 是远程 `https://` 引用
    /// 还是内联 `data:…;base64,` 载荷。代理原样透传多模态响应体，但其
    /// prompt 守卫（413 硬上限、空壳不重试软限制）不能被糊弄：把一张 base64
    /// 图片按 `chars/4` 计数会把估算放大好几个数量级，从而用 413 拒掉一个
    /// 合法请求；而只算 URL 又会低估，让过长的 prompt 漏过去。
    /// 默认 1500。0 回退到 unknown-part 成本。
    /// 可通过 `NVIDIA_EST_IMAGE_TOKEN_COST` 覆盖。
    #[serde(default = "default_est_image_token_cost")]
    pub est_image_token_cost: u64,
    /// `{type:"input_audio",…}` 块中每 *KiB* base64 音频载荷的 token 成本，
    /// 上限为 `est_audio_token_cap`。默认 16。0 回退到 unknown-part 成本。
    /// 可通过 `NVIDIA_EST_AUDIO_TOKEN_PER_KB` 覆盖。
    #[serde(default = "default_est_audio_token_per_kb")]
    pub est_audio_token_per_kb: u64,
    /// 对单个块 audio 估算的硬上限，免得一个超大 clip 把估算撑爆。
    /// 默认 10000。可通过 `NVIDIA_EST_AUDIO_TOKEN_CAP` 覆盖。
    #[serde(default = "default_est_audio_token_cap")]
    pub est_audio_token_cap: u64,
    /// 对任何无法识别形状的 content part（未知 `type`，或其专属成本为 0 的
    /// 已知 type）施加的上限：会按其序列化的 `chars/4` 计数但被钳到此，
    /// 这样某个意外字段里的一团 base64 blob 不会把估算撑爆，但仍然算进去
    /// *一点东西*。默认 2000。0 表示完全忽略 unknown parts。
    /// 可通过 `NVIDIA_EST_UNKNOWN_PART_TOKEN_CAP` 覆盖。
    #[serde(default = "default_est_unknown_part_token_cap")]
    pub est_unknown_part_token_cap: u64,

    /// 用于 max_tokens 校验的可选上限。任何 max_tokens > 此值的请求会让该
    /// 字段被丢弃（改用模型默认值）。默认 100000。
    /// 可通过 `MAX_TOKENS_MAX` 环境变量覆盖。
    #[serde(default = "default_max_tokens_max")]
    pub max_tokens_max: u64,

    // ==================== 并发限制（Priority 2）====================
    /// 每个模型的最大并发上游请求数。当某模型并发达到上限时，新请求会被
    /// 排队（最长 `concurrency_queue_timeout_ms`）或以 503 拒绝。
    /// 默认：空（无限制）。可通过
    /// `NVIDIA_CONCURRENCY_LIMIT_PER_MODEL`（JSON map）覆盖。
    #[serde(default)]
    pub concurrency_limit_per_model: std::collections::HashMap<String, u32>,

    /// 为拿到一个并发槽位而等待的最长时间（毫秒）。
    /// 若队列满这么久仍无槽位，则带 Retry-After 返回 503。
    /// 默认 5000（5s）。可通过 `NVIDIA_CONCURRENCY_QUEUE_TIMEOUT_MS` 覆盖。
    #[serde(default = "default_concurrency_queue_timeout_ms")]
    pub concurrency_queue_timeout_ms: u64,

    // ==================== 超时调优（Priority 3）====================
    /// 流式请求准备及后续每次读空闲的时限。0 继承 request_timeout_seconds。
    #[serde(default = "default_request_timeout_streaming_seconds")]
    pub request_timeout_streaming_seconds: u64,

    // ==================== 网络韧性（Priority 4）====================
    /// 上游连接超时（秒）。默认 5。
    /// 可通过 NVIDIA_UPSTREAM_CONNECT_TIMEOUT_SECONDS 覆盖。
    #[serde(default = "default_upstream_connect_timeout_secs")]
    pub upstream_connect_timeout_secs: u64,

    /// 上游连接池空闲超时（秒）。默认 90。
    /// 可通过 NVIDIA_UPSTREAM_POOL_IDLE_TIMEOUT_SECONDS 覆盖。
    #[serde(default = "default_upstream_pool_idle_timeout_secs")]
    pub upstream_pool_idle_timeout_secs: u64,

    /// 重试抖动（毫秒）。叠加到指数退避之上。默认 100。
    /// 可通过 NVIDIA_RETRY_JITTER_MS 覆盖。
    #[serde(default = "default_retry_jitter_ms")]
    pub retry_jitter_ms: u64,

    // ==================== 全局网络熔断 ====================
    /// 全局网络熔断阈值：**跨 key** 连续 N 次网络错误（connect timeout / EOF）
    /// 后打开，在滚动窗口内对后续请求直接 503 + `Retry-After`（不发起上游调用）。
    /// 网络故障与本机网络/上游整体性相关、与 key 无关（failure.log 2026-09-23
    /// 爆发：25 个 key 全部出现同样的 connect timeout），per-key 冷却治不了它；
    /// 熔断省掉每请求 ~10s 的双 connect 超时，也给网络恢复留时间。任一次上游
    /// 成功都会立即重置计数。0 = 禁用熔断。默认 5。
    /// 可通过 NVIDIA_NETWORK_BREAKER_THRESHOLD 覆盖。
    #[serde(default = "default_network_breaker_threshold")]
    pub network_breaker_threshold: u64,

    /// 全局网络熔断的滚动窗口（秒）。每次网络错误都刷新截止时间；窗口到期自动
    /// 过期（无探测），下一次真实请求重新尝试上游。默认 30。
    /// 可通过 NVIDIA_NETWORK_BREAKER_WINDOW_SECONDS 覆盖。
    #[serde(default = "default_network_breaker_window_secs")]
    pub network_breaker_window_secs: u64,
}

/// 用于取得默认 pre-clamp map 的公开封装（供测试使用）。
pub fn default_empty_shell_pre_clamp_max_tokens() -> std::collections::HashMap<String, u64> {
    let mut m = std::collections::HashMap::new();
    // 8192，不是 32000：GLM 类模型（~128k 上下文）在 `prompt + max_tokens`
    // 超过其剩余预算时会返回一个 HTTP-200 空壳。failure.log 显示全部 216 个
    // 首次尝试空壳的 max_tokens 都带 32000（一旦把 ~107k+ 的 prompt 算进去
    // 后就是那个空输出预算）。钳到 8192 可为最多 ~120k 的 prompt 留出输出空间。
    m.insert("z-ai/glm-5.2".to_string(), 8192);
    m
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

fn default_request_timeout_seconds() -> u64 {
    600
}

fn default_request_timeout_streaming_seconds() -> u64 {
    0
}

fn default_inject_stream_usage() -> bool {
    true
}

fn default_synthesize_empty_choices() -> bool {
    true
}

fn default_retry_on_empty_shell() -> bool {
    true
}

fn default_empty_shell_retry_max_tokens() -> u64 {
    8192
}

fn default_empty_shell_retry_attempts() -> u32 {
    2
}

fn default_empty_shell_probe_before_retry() -> bool {
    true
}

fn default_empty_shell_retry_backoff_base_ms() -> u64 {
    500
}

fn default_empty_shell_retry_backoff_max_ms() -> u64 {
    5000
}

fn default_empty_shell_no_retry_prompt_tokens() -> u64 {
    90000
}

/// 硬 prompt-token 全局上限默认值的公开封装。供 `proxy.rs` / `key_pool.rs` /
/// `integration_test.rs` 中的测试脚手架使用，使其手工构造的 `Config` 遵循
/// 生产默认值而无需重述该字面量（与 `default_empty_shell_pre_clamp_max_tokens`
/// 镜像对应）。
///
/// 默认 **0 = 不限制**（2026-10-10 起）。历史上是 90000，后来按 kimi-k3 的
/// 256K 窗口调到 220000；2026-10-04 它把 glm-5.3-flash（实测窗口 ≥324k 真实
/// token）在 est 220k 处连续误杀 28 次——est/real 比随语言与代码构成漂移
/// （本仓库会话实测 ≈1.47），任何全局值都注定对部分模型失配。此后 413 上限
/// 的语义改为"默认不限，按模型 opt-in"（`request_max_prompt_tokens_per_model`
/// 命中才拦）。90k 空壳-era 的全部实测来自 glm-5.2 ~128k 窗口；若 glm-5.2
/// 路径复活，用 per-model 条目为它单独设上限，而不是回抬全局值。
pub fn default_request_max_prompt_tokens() -> u64 {
    0
}

fn default_est_image_token_cost() -> u64 {
    1500
}

fn default_est_audio_token_per_kb() -> u64 {
    16
}

fn default_est_audio_token_cap() -> u64 {
    10000
}

fn default_est_unknown_part_token_cap() -> u64 {
    2000
}

fn default_circuit_breaker_threshold() -> u32 {
    3
}

fn default_circuit_breaker_per_model() -> bool {
    true
}

fn default_retry_on_503() -> bool {
    true
}

fn default_probe_before_503_retry() -> bool {
    true
}

fn default_retry_on_500() -> bool {
    true
}

fn default_concurrency_queue_timeout_ms() -> u64 {
    5000
}

fn default_upstream_connect_timeout_secs() -> u64 {
    5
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

fn default_max_tokens_max() -> u64 {
    100_000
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
        let masked_keys: Vec<String> = self.keys.iter().map(|k| mask_key(k)).collect();
        f.debug_struct("Config")
            .field("listen_addr", &self.listen_addr)
            .field("base_url", &self.base_url)
            .field(
                "keys",
                &format!("<{} keys: {:?}>", self.keys.len(), masked_keys),
            )
            .field("rate_limiter", &self.rate_limiter)
            .field("cooldown", &self.cooldown)
            .field("health_check", &self.health_check)
            .field("observability", &self.observability)
            .field("request_timeout_seconds", &self.request_timeout_seconds)
            .field(
                "request_timeout_streaming_seconds",
                &self.request_timeout_streaming_seconds,
            )
            .field("retry", &self.retry)
            .field("model_aliases", &self.model_aliases)
            .field("allow_local_base_url", &self.allow_local_base_url)
            .field("inject_stream_usage", &self.inject_stream_usage)
            .field("synthesize_empty_choices", &self.synthesize_empty_choices)
            .field("retry_on_empty_shell", &self.retry_on_empty_shell)
            .field(
                "empty_shell_retry_max_tokens",
                &self.empty_shell_retry_max_tokens,
            )
            .field(
                "empty_shell_retry_attempts",
                &self.empty_shell_retry_attempts,
            )
            .field(
                "empty_shell_probe_before_retry",
                &self.empty_shell_probe_before_retry,
            )
            .field(
                "empty_shell_retry_backoff_base_ms",
                &self.empty_shell_retry_backoff_base_ms,
            )
            .field(
                "empty_shell_retry_backoff_max_ms",
                &self.empty_shell_retry_backoff_max_ms,
            )
            .field(
                "empty_shell_pre_clamp_max_tokens",
                &self.empty_shell_pre_clamp_max_tokens,
            )
            .field(
                "empty_shell_no_retry_prompt_tokens",
                &self.empty_shell_no_retry_prompt_tokens,
            )
            .field("request_max_prompt_tokens", &self.request_max_prompt_tokens)
            .field(
                "request_max_prompt_tokens_per_model",
                &self.request_max_prompt_tokens_per_model,
            )
            .field("est_image_token_cost", &self.est_image_token_cost)
            .field("est_audio_token_per_kb", &self.est_audio_token_per_kb)
            .field("est_audio_token_cap", &self.est_audio_token_cap)
            .field(
                "est_unknown_part_token_cap",
                &self.est_unknown_part_token_cap,
            )
            .field("circuit_breaker_threshold", &self.circuit_breaker_threshold)
            .field("circuit_breaker_per_model", &self.circuit_breaker_per_model)
            .field("max_tokens_max", &self.max_tokens_max)
            .field("request_body_max_bytes", &self.request_body_max_bytes)
            .field(
                "concurrency_limit_per_model",
                &self.concurrency_limit_per_model,
            )
            .field(
                "concurrency_queue_timeout_ms",
                &self.concurrency_queue_timeout_ms,
            )
            .field(
                "request_timeout_streaming_seconds",
                &self.request_timeout_streaming_seconds,
            )
            .field(
                "upstream_connect_timeout_secs",
                &self.upstream_connect_timeout_secs,
            )
            .field(
                "upstream_pool_idle_timeout_secs",
                &self.upstream_pool_idle_timeout_secs,
            )
            .field("retry_jitter_ms", &self.retry_jitter_ms)
            .field("network_breaker_threshold", &self.network_breaker_threshold)
            .field(
                "network_breaker_window_secs",
                &self.network_breaker_window_secs,
            )
            .field(
                "auth",
                &format!(
                    "AuthConfig {{ enabled: {}, bearer_token: {}, admin_token: {} }}",
                    self.auth.enabled,
                    if self.auth.bearer_token.is_empty() {
                        "<none>"
                    } else {
                        "<set>"
                    },
                    if self.auth.admin_token.is_empty() {
                        "<none>"
                    } else {
                        "<set>"
                    }
                ),
            )
            .finish()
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

/// 代理 → NVIDIA 的重试/上游错误策略。
///
/// 只有 *不带* `Retry-After` 的 401 才会触发对另一个健康 key 的、带指数
/// 退避的重试。每一次这样的失败尝试都会累加该 key 的 `fail_count`；
/// 一旦达到 `auth_fail_threshold`，该 key 被移入 `KeyState::Disabled` 且不再
/// 被获取。必须有一轮后台健康探测看到成功，该 key 才会被重新激活。
///
/// 带 `Retry-After` 的 401，以及不论是否带 `Retry-After` 的 429/403，都
/// *不*重试：它们是确定性的上游决策（按 key 限流 / 地区 / 账号门控），
/// 换个 key 重试只会把整池都烧光。`Retry-After` 值会冷却涉事 key；否则
/// 响应原样返回给客户端不做改动。
#[derive(Debug, Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct RetryConfig {
    /// 每个客户端请求的最大重试次数（不含首次尝试）。默认 3。
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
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
    /// key 的最大次数。与 `max_retries`（上游 401 重试预算）解耦，使
    /// key 切换与按 auth 失败重试可独立调参。默认与 `max_retries` 相同。
    #[serde(default = "default_max_key_switches")]
    pub max_key_switches: u32,
}

fn default_max_retries() -> u32 {
    3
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
    #[serde(default = "default_enable_metrics")]
    pub enable_metrics: bool,
    #[serde(default = "default_metrics_path")]
    pub metrics_path: String,
    #[serde(default = "default_log_level")]
    pub log_level: String,
}

fn default_enable_metrics() -> bool {
    true
}
fn default_metrics_path() -> String {
    "/metrics".to_string()
}
fn default_log_level() -> String {
    "info".to_string()
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            enable_metrics: default_enable_metrics(),
            metrics_path: default_metrics_path(),
            log_level: default_log_level(),
        }
    }
}

impl Config {
    pub fn load() -> Result<Self, Box<dyn std::error::Error>> {
        Self::read_config(true)
    }
    pub fn load_for_preview() -> Result<Self, Box<dyn std::error::Error>> {
        Self::read_config(false)
    }
    fn read_config(require_keys: bool) -> Result<Self, Box<dyn std::error::Error>> {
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
        Self::parse_config(&content, require_keys)
    }

    pub(crate) fn from_source(content: &str) -> Result<Self, Box<dyn std::error::Error>> {
        Self::parse_config(content, true)
    }
    fn parse_config(content: &str, require_keys: bool) -> Result<Self, Box<dyn std::error::Error>> {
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

        config.validate_inner(require_keys)?;
        Ok(config)
    }

    /// 在所有 override 都应用之后校验配置值。拦截那些否则会在运行时
    /// 表现为 401/404 失败的 placeholder/fake 值。
    pub fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.validate_inner(true)
    }
    fn validate_inner(&self, require_keys: bool) -> Result<(), Box<dyn std::error::Error>> {
        let addr = self
            .listen_addr
            .parse::<SocketAddr>()
            .map_err(|_| "listen_addr 必须是 IP:port")?;
        if !addr.ip().is_loopback() && !self.auth.enabled && !self.auth.allow_unauthenticated_public
        {
            return Err("非回环监听须开启 auth.enabled，或显式配置 auth.allow_unauthenticated_public = true".into());
        }
        self.model_limits()?;
        let valid_target = |id: &String| {
            !id.is_empty()
                && id.len() <= 256
                && id.bytes().all(|b| b.is_ascii_graphic())
                && self.model_aliases.get(id).is_none_or(|target| target == id)
        };
        if !self.alias_fallback_timeout_seconds.keys().all(|alias| {
            self.model_aliases
                .get(alias)
                .is_some_and(|id| self.model_fallbacks.contains_key(id))
        }) {
            return Err("alias_fallback_timeout_seconds 必须使用已配置备用链的别名".into());
        }
        if self
            .slow_model
            .as_ref()
            .is_some_and(|s| s.header_seconds == 0 || s.consecutive == 0 || s.cooldown_seconds == 0)
        {
            return Err("slow_model 的三个参数都必须大于零".into());
        }
        if let Some(s) = &self.scheduled_probe {
            let mut seen = std::collections::HashSet::new();
            if s.interval_seconds < 60
                || s.timeout_seconds == Some(0)
                || s.models.is_empty()
                || !s.models.iter().all(|id| {
                    valid_target(id)
                        && seen.insert(id)
                        && (self.model_aliases.values().any(|m| m == id)
                            || self.model_fallbacks.contains_key(id)
                            || self.model_fallbacks.values().flatten().any(|m| m == id))
                })
            {
                return Err(
                    "scheduled_probe 需要至少 60 秒的间隔、正超时以及已配置且不重复的实际模型 ID"
                        .into(),
                );
            }
        }
        if !self.model_header_timeout_seconds.keys().all(valid_target) {
            return Err("model_header_timeout_seconds 须使用真实模型 ID".into());
        }
        if !self.model_capabilities.keys().all(valid_target) {
            return Err("model_capabilities 须使用真实模型 ID".into());
        }
        for (primary, backups) in &self.model_fallbacks {
            let mut seen = std::collections::HashSet::new();
            if backups.is_empty()
                || backups.len() > 4
                || std::iter::once(primary)
                    .chain(backups)
                    .any(|id| !valid_target(id) || !seen.insert(id))
            {
                return Err(
                    "model_fallbacks 须使用真实模型 ID，配置 1 到 4 个互异且不同于主模型的备用目标"
                        .into(),
                );
            }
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
        if require_keys && self.keys.is_empty() {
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

        // 若单请求超时短到会撞上 LLM 正常响应延迟，则告警。
        // failure.log 里出现过 chat completions 上 timeout=1s，几乎可肯定是
        // 误配置。
        if self.request_timeout_seconds > 0 && self.request_timeout_seconds < 5 {
            warn!(
                "request_timeout_seconds={} 过短；非流式请求建议 30 秒以上",
                self.request_timeout_seconds
            );
        }
        // 若配置了流式超时但过短，则告警
        if self.request_timeout_streaming_seconds > 0 && self.request_timeout_streaming_seconds < 5
        {
            warn!(
                "request_timeout_streaming_seconds={} 过短；流式建议 60 秒以上",
                self.request_timeout_streaming_seconds
            );
        }

        // 硬 prompt 软上限（`empty_shell_no_retry_prompt_tokens`，413 以下的软不重试
        // 阈值）与硬上限（`request_max_prompt_tokens`，413 入口拒绝）必须**相等**——
        // 两者之间任何灰带都会复活 forbidden 灰带（见
        // `default_request_max_prompt_tokens` 文档里两轮实测：[90k,95k) 的灰带让 32/32
        // /compact 空壳、客户端重试约 10 分钟）。这里只在"硬上限严格高于软不重试阈值"
        // 时 warn——逆向默认就是两者相等。不阻断启动（运维可能在调试期主动留灰带）。
        // 2026-10-10 起硬上限默认 0（不限）、按模型 opt-in（per_model map 命中才拦），
        // 所以此 warn 默认沉默，仅在运维显式配置了全局上限时可能触发。
        if self.request_max_prompt_tokens > 0
            && self.empty_shell_no_retry_prompt_tokens > 0
            && self.request_max_prompt_tokens > self.empty_shell_no_retry_prompt_tokens
        {
            warn!(
                "request_max_prompt_tokens={} > empty_shell_no_retry_prompt_tokens={}；\
                 硬上限高于软不重试阈值会在其间复活「打一发就过但注定空壳 + 误导 502」的灰带。\
                 建议二者相等。",
                self.request_max_prompt_tokens, self.empty_shell_no_retry_prompt_tokens
            );
        }
        // per-model 条目也会形成同样的灰带：该模型的生效上限若高于全局软不重试
        // 阈值，超阈值的请求在入口放行、空壳后却跳过重试，正好落回「一次空壳 +
        // 502」模式。与上面全局 warn 同理：提醒、不阻断。
        if self.empty_shell_no_retry_prompt_tokens > 0 {
            for (m, cap) in &self.request_max_prompt_tokens_per_model {
                if *cap > self.empty_shell_no_retry_prompt_tokens {
                    warn!(
                        model = %m,
                        request_max_prompt_tokens_per_model = cap,
                        empty_shell_no_retry_prompt_tokens =
                            self.empty_shell_no_retry_prompt_tokens,
                        "per-model 硬上限高于软不重试阈值会在其间复活「打一发就过但注定空壳 \
                         + 误导 502」的灰带；建议二者相等或硬上限更低。"
                    );
                }
            }
        }
        // 反向灰带：`request_max < no_retry`。软不重试阈值的语义是"prompt 超过这个
        // 就不再耗一次重试"；硬上限是"超过这个就在入口直接 413 拒绝"。如果硬上限
        // 严格低于软阈值，那么凡是超过硬上限的请求都被 413 拒绝在门外、根本到
        // 不了 `no_retry` 判定——`empty_shell_no_retry_prompt_tokens` 实际上是个死
        // 值、永不生效。它不会复活 forbidden 灰带（更小的硬上限是保守的），但启
        // 用的 `retry_on_empty_shell` 在硬上限以内的合法请求上仍按 `no_retry` 截断
        // 是无意义的。运维多半是调整其中一个忘了同步另一个；用 warn 提醒，不打
        // 断启动（值合法、只是配置意图与生效行为不符）。
        if self.request_max_prompt_tokens > 0
            && self.empty_shell_no_retry_prompt_tokens > 0
            && self.request_max_prompt_tokens < self.empty_shell_no_retry_prompt_tokens
        {
            warn!(
                "request_max_prompt_tokens={} < empty_shell_no_retry_prompt_tokens={}；\
                 硬上限低于软不重试阈值，令 `empty_shell_no_retry_prompt_tokens` 成为死值——\
                 超过硬上限的请求在入口被 413 拦下、到不了 no_retry 判定。建议二者相等。",
                self.request_max_prompt_tokens, self.empty_shell_no_retry_prompt_tokens
            );
        }

        // 前门鉴权开启却没配 bearer_token：见 `validate_auth` 的完整说明。
        // 一并入 `validate` 让 `Config::load` 自动 fail-fast。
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
                    .any(|&i| i == 0 || (require_keys && i > self.keys.len()) || !grouped.insert(i))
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

    /// 同一上游目标共用并发槽。别名和目标配置冲突时拒绝启动。
    pub(crate) fn model_limits(&self) -> Result<std::collections::HashMap<String, u32>, String> {
        let mut limits = std::collections::HashMap::new();
        for (name, &limit) in &self.concurrency_limit_per_model {
            let target = self.model_aliases.get(name).unwrap_or(name);
            if limits
                .insert(target.clone(), limit)
                .is_some_and(|previous| previous != limit)
            {
                return Err(format!("conflicting concurrency limits for {target}"));
            }
        }
        Ok(limits)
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

    /// 把一个 NVIDIA_* 环境变量 override 解析进目标字段，失败时告警，
    /// 而非静默丢弃。把坏值留在日志里，可让运维发现一个原本很难察觉的
    /// 手误（如 `NVIDIA_REQUEST_MAX_PROMPT_TOKENS=90kk`）——否则
    /// override 会被忽略，默认/已配置值静默保留，此前这让该操作看起来像
    /// 一次没有任何诊断的无操作。
    ///
    /// 返回 `true` = override 成功应用；`false` = 解析失败（已 warn）。调用方
    ///（`apply_env_overrides`）用它收集"已生效 override"清单，在启动时 info 一行，
    /// 让运维能确认一堆 `NVIDIA_*` 旋钮里到底哪些命中了——解析失败的那条已有 warn，
    /// 但解析成功一直是静默的，此前 40+ 旋钮下难以确认 override 是否生效。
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

    /// 与 `env_parse_into` 相同，但用于可 serde 反序列化的 override
    ///（两个 `*_per_model` JSON-map 字段）。解析错误的告警用 `Display`，
    /// 因为 serde_json 的错误在 Debug-friendly 上并不一致。
    fn env_json_into<T: serde::de::DeserializeOwned>(
        key: &str,
        value: &str,
        target: &mut T,
    ) -> bool {
        match serde_json::from_str::<T>(value) {
            Ok(v) => {
                *target = v;
                true
            }
            Err(e) => {
                warn!(
                    env = key,
                    error = %e,
                    "忽略格式错误的 NVIDIA_* JSON override；使用已配置/默认值",
                );
                false
            }
        }
    }

    /// 应用所有 `NVIDIA_*` 环境变量 override，并在结束时输出一条 info，列出
    /// **实际生效**的 override 名（不含 `NVIDIA_` 前缀的小写形）。注意：一个
    /// `NVIDIA_*` 变量是否被认得取决于下面 match 中的分支；只被覆盖到目标字段、
    /// 且解析成功，才算"命中"。不在其列的 `NVIDIA_*` 变量名（拼错、或本版本尚未
    /// 接线的字段）不会被列入，也不 warn——它们仍是无操作，保留运维自行核对。
    /// 单条解析失败已由上面的 helper warn；这里只汇总成功的那批。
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
                "observability_enable_metrics" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.observability.enable_metrics
                )),
                "observability_metrics_path" => {
                    config.observability.metrics_path = value;
                    applied.push(key_lower.clone());
                }
                "observability_log_level" => {
                    config.observability.log_level = value;
                    applied.push(key_lower.clone());
                }
                "request_timeout_seconds" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.request_timeout_seconds
                )),
                "retry_max_retries" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.retry.max_retries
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
                "synthesize_empty_choices" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.synthesize_empty_choices
                )),
                "retry_on_empty_shell" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.retry_on_empty_shell
                )),
                "empty_shell_retry_max_tokens" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.empty_shell_retry_max_tokens
                )),
                "empty_shell_retry_attempts" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.empty_shell_retry_attempts
                )),
                "empty_shell_probe_before_retry" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.empty_shell_probe_before_retry
                )),
                "circuit_breaker_threshold" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.circuit_breaker_threshold
                )),
                "circuit_breaker_per_model" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.circuit_breaker_per_model
                )),
                "empty_shell_retry_backoff_base_ms" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.empty_shell_retry_backoff_base_ms
                )),
                "empty_shell_retry_backoff_max_ms" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.empty_shell_retry_backoff_max_ms
                )),
                "empty_shell_pre_clamp_max_tokens" => record!(Self::env_json_into(
                    key,
                    &value,
                    &mut config.empty_shell_pre_clamp_max_tokens
                )),
                "empty_shell_no_retry_prompt_tokens" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.empty_shell_no_retry_prompt_tokens
                )),
                "request_max_prompt_tokens" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.request_max_prompt_tokens
                )),
                "request_max_prompt_tokens_per_model" => record!(Self::env_json_into(
                    key,
                    &value,
                    &mut config.request_max_prompt_tokens_per_model
                )),
                "est_image_token_cost" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.est_image_token_cost
                )),
                "est_audio_token_per_kb" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.est_audio_token_per_kb
                )),
                "est_audio_token_cap" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.est_audio_token_cap
                )),
                "est_unknown_part_token_cap" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.est_unknown_part_token_cap
                )),
                "max_tokens_max" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.max_tokens_max
                )),
                "request_body_max_bytes" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.request_body_max_bytes
                )),
                "retry_on_503" => {
                    record!(Self::env_parse_into(key, &value, &mut config.retry_on_503))
                }
                "probe_before_503_retry" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.probe_before_503_retry
                )),
                "retry_on_500" => {
                    record!(Self::env_parse_into(key, &value, &mut config.retry_on_500))
                }
                "request_timeout_streaming_seconds" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.request_timeout_streaming_seconds
                )),
                "concurrency_limit_per_model" => record!(Self::env_json_into(
                    key,
                    &value,
                    &mut config.concurrency_limit_per_model
                )),
                "concurrency_queue_timeout_ms" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.concurrency_queue_timeout_ms
                )),
                "upstream_connect_timeout_secs" => record!(Self::env_parse_into(
                    key,
                    &value,
                    &mut config.upstream_connect_timeout_secs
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
mod config_validation_tests {
    use super::*;

    fn base_valid_config() -> Config {
        Config {
            listen_addr: "127.0.0.1:8888".to_string(),
            base_url: "https://integrate.api.nvidia.com".to_string(),
            keys: vec!["nvapi-realvalidkey1234567890".to_string()],
            rate_limiter: RateLimiterConfig {
                qps_per_key: 0.65,
                burst: 8,
                token_wait_ms: 200,
                ..Default::default()
            },
            cooldown: CooldownConfig {
                base_seconds: 60,
                max_seconds: 600,
                scan_interval_seconds: 5,
            },
            health_check: HealthCheckConfig {
                interval_seconds: 30,
                timeout_seconds: 5,
                max_consecutive_failures: 3,
            },
            observability: ObservabilityConfig {
                enable_metrics: true,
                metrics_path: "/metrics".to_string(),
                log_level: "info".to_string(),
            },
            request_timeout_seconds: 60,
            request_timeout_streaming_seconds: 0,
            retry: RetryConfig::default(),
            model_aliases: std::collections::HashMap::new(),
            model_fallbacks: Default::default(),
            model_capabilities: Default::default(),
            model_fallback_timeout_seconds: 0,
            model_header_timeout_seconds: Default::default(),
            alias_fallback_timeout_seconds: Default::default(),
            slow_model: None,
            scheduled_probe: None,
            allow_local_base_url: false,
            auth: AuthConfig::default(),
            inject_stream_usage: true,
            synthesize_empty_choices: true,
            retry_on_empty_shell: true,
            empty_shell_retry_max_tokens: 8192,
            empty_shell_retry_attempts: 2,
            empty_shell_probe_before_retry: true,
            empty_shell_retry_backoff_base_ms: 500,
            empty_shell_retry_backoff_max_ms: 5000,
            empty_shell_pre_clamp_max_tokens: default_empty_shell_pre_clamp_max_tokens(),
            empty_shell_no_retry_prompt_tokens: default_empty_shell_no_retry_prompt_tokens(),
            request_max_prompt_tokens: default_request_max_prompt_tokens(),
            request_max_prompt_tokens_per_model: std::collections::HashMap::new(),
            est_image_token_cost: default_est_image_token_cost(),
            est_audio_token_per_kb: default_est_audio_token_per_kb(),
            est_audio_token_cap: default_est_audio_token_cap(),
            est_unknown_part_token_cap: default_est_unknown_part_token_cap(),
            circuit_breaker_threshold: 3,
            circuit_breaker_per_model: true,
            retry_on_503: true,
            probe_before_503_retry: true,
            retry_on_500: true,
            max_tokens_max: 100_000,
            concurrency_limit_per_model: std::collections::HashMap::new(),
            concurrency_queue_timeout_ms: 5000,
            upstream_connect_timeout_secs: 5,
            upstream_pool_idle_timeout_secs: 90,
            retry_jitter_ms: 100,
            network_breaker_threshold: default_network_breaker_threshold(),
            network_breaker_window_secs: default_network_breaker_window_secs(),
            request_body_max_bytes: crate::config::default_request_body_max_bytes(),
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
    fn equal_prompt_ceilings_passes_silently() {
        // 新默认（2026-10-10）：硬上限 0（不限、按模型 opt-in）＋软不重试阈值
        // 90000。全局软=硬相等的原则只在**显式配置了**硬上限时适用（见
        // `hard_ceiling_above_soft_no_retry_warns_but_passes`）；默认 0 意味
        // 着 413 守卫整体短路，软阈值继续独立管空壳重试旁路。
        let cfg = base_valid_config();
        assert_eq!(
            cfg.request_max_prompt_tokens, 0,
            "base fixture 应保持新默认硬上限 0（不限）"
        );
        assert_eq!(
            cfg.empty_shell_no_retry_prompt_tokens, 90_000,
            "软不重试阈值默认不变"
        );
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn hard_ceiling_above_soft_no_retry_warns_but_passes() {
        // 硬上限严格高于软不重试阈值——复活灰带。validate 不阻断（只 warn），
        // 但仍要 ok（运维可能在调试期主动留灰带）。
        let mut cfg = base_valid_config();
        cfg.request_max_prompt_tokens = 100_000;
        cfg.empty_shell_no_retry_prompt_tokens = 90_000;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn soft_below_hard_when_equal_is_fine() {
        // 软 == 硬，或硬低于软都不触发告警分支（本测试只覆盖等号路径）。
        let mut cfg = base_valid_config();
        cfg.request_max_prompt_tokens = 90_000;
        cfg.empty_shell_no_retry_prompt_tokens = 90_000;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn disabled_ceilings_skip_gray_zone_check() {
        // 任一为 0（关闭）时跳过该告警分支，validate 仍 ok。
        let mut cfg = base_valid_config();
        cfg.request_max_prompt_tokens = 0;
        cfg.empty_shell_no_retry_prompt_tokens = 90_000;
        assert!(cfg.validate().is_ok());

        let mut cfg = base_valid_config();
        cfg.request_max_prompt_tokens = 100_000;
        cfg.empty_shell_no_retry_prompt_tokens = 0;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn per_model_ceiling_above_soft_no_retry_warns_but_passes() {
        // per-model 条目高于软不重试阈值时 warn、不阻断——与全局灰带告警
        // 同一原则（运维可能在调试期主动留灰带）。
        let mut cfg = base_valid_config();
        cfg.request_max_prompt_tokens = 0;
        cfg.request_max_prompt_tokens_per_model = [
            ("z-ai/glm-5.2".to_string(), 250_000u64),
            ("moonshotai/kimi-k3".to_string(), 220_000u64),
        ]
        .into_iter()
        .collect();
        cfg.empty_shell_no_retry_prompt_tokens = 90_000;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn per_model_ceiling_at_or_below_soft_no_retry_passes_silently() {
        // per-model 条目 ≤ 软阈值：无灰带，validate ok（这是推荐形态——
        // 为模型配的上限应让其注定失败请求先 413 而非空壳后跳重试）。
        let mut cfg = base_valid_config();
        cfg.request_max_prompt_tokens_per_model = [
            ("z-ai/glm-5.2".to_string(), 90_000u64),
            ("moonshotai/kimi-k3".to_string(), 80_000u64),
        ]
        .into_iter()
        .collect();
        assert!(cfg.validate().is_ok());
    }

    // ── M-tier 数值边界校验测试 ──────────────────────────────────────────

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
