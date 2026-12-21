# 配置与接口参考

[返回首页](../README.md) · [完整示例](../config.toml.example) · [排查问题](README.zh-CN.md)

## 模型故障转移与热加载

在 TOML 顶层设置等待响应头的时限，把备用模型表放在文件末尾。下面的模型名仅供示例，启用前请验证目标支持当前应用的消息、工具和上下文长度。

```toml
model_fallback_timeout_seconds = 180

[model_fallbacks]
"z-ai/glm-5.3-flash" = ["qwen/qwen4-35b-a3b"]
```

- 仅对 `POST /v1/chat/completions` 生效。先解析别名，再按主模型的实际 ID 查表，每条链允许 1 到 4 个不同的备用 ID。只按该列表依次尝试。
- 模型退役、明确降级、模型熔断、上游 502 或 504，以及启用重试的 500 或 503 可触发切换。有效的限流等待信号、401、403、404、429 和普通参数错误不会触发模型切换。已向客户端交付的流不会重放。
- `model_fallback_timeout_seconds` 默认 0，表示只使用原有请求时限。正值只在还有备用目标和重试预算时限制等待响应头的时间。所有推理尝试仍共享 `retry.max_retries` 和总时限。代理超时后上游仍可能继续计算，备用调用可能增加额度消耗。
- 拥有备用列表的请求可通过 `X-Proxy-Model` 和 `X-Proxy-Failover` 查看最终模型及切换次数。超过备用模型输入上限会跳过该目标。不同模型的回答、工具支持和上下文容量可能不同。
- 保存配置文件后，服务每秒读取一次，连续两次内容相同才应用。支持密钥、别名、备用列表、能力声明、请求超时、重试、模型并发上限和提示限制等。鉴权、监听、上游地址等变更需要重启。发生解析错误或含需重启的变更时，整次更新都不应用。详见[热加载范围](README.zh-CN.md#热加载范围)。

### 按别名设置等待窗口

先启用上面的备用链。在文件末尾加入下表，键必须是指向带备用链主模型的现有别名。旧配置中如未添加 `my-reasoning`，可先在 `[model_aliases]` 中将它指向 GLM，或省略对应的窗口设置。

```toml
[alias_fallback_timeout_seconds]
"my-chat" = 30
"my-reasoning" = 180
```

该值仅作用于主模型，须有兼容备用和剩余重试预算。未配置别名时，优先使用目标的 `model_header_timeout_seconds`，缺省才使用全局切换窗口。设置别名窗口后，它取代全局值。若目标还有正数硬时限，取两者中更短的正数。别名值 0 取消该别名的切换计时，目标硬时限和请求总时限依然有效。可用 `--explain-route my-chat --requires tools,streaming` 检查。

### 慢模型暂避与自动恢复

以下示例默认不启用。三个字段均为正整数，时间单位为秒。

```toml
[slow_model]
header_seconds = 90
consecutive = 2
cooldown_seconds = 120
```

- 同一主模型的别名共享状态。只在有兼容备用且有切换预算时计入。收到成功响应头耗时达到 90 秒，或达到该阈值后等响应头超时、连接断开，记为一次慢响应。更快的成功响应清零。30 秒的短别名超时不会累计为 90 秒慢响应。
- 慢响应若已成功，照常交付。长等后断连可将剩余机会给备用，避免再次长等。达到连续次数后，接下来 120 秒有兼容备用的请求跳过主模型。跳过不花主模型的推理额度。
- 暂避到期后，下一个符合条件的真实请求尝试主模型，其他请求暂走备用。快速成功恢复，仍慢则再次暂避。恢复请求取消会释放试用资格。该机制不主动发起额外推理，离线预览也不会模拟实时状态。

### 定时体检

添加下表会消耗真实推理额度。删除整张表可停止。示例使用已配置的真实模型 ID，两者需在别名目标或备用链中出现。

```toml
[scheduled_probe]
interval_seconds = 1800
timeout_seconds = 180
models = ["z-ai/glm-5.3-flash", "qwen/qwen4-35b-a3b"]
```

至少间隔 60 秒，省略超时时默认 120 秒。首次等待一个完整间隔，每次轮到一个模型，仅发送一条短中文流式检查，最多输出 512 个 token。上次结束后再计时，示例每天最多约 48 次，两模型合计。没有可用密钥、额度或并发名额时跳过，遵守上游的 Retry-After。检查不走备用、不重放用户内容、不改能力表。最新结果仅在内存中保留，不计入业务延迟。与启动时查询模型目录的健康检查分开。

### 按请求筛选备用模型

例如在本地验证后，发现一个候选只能处理文本，可以这样配置。下例的 ID 都是占位符，使用前请换成实际目标。与上一段的 `[model_fallbacks]` 表合并使用，避免重复声明表头。

```toml
[model_fallbacks]
"vendor/primary" = ["vendor/text-only", "vendor/agent"]

[model_capabilities."vendor/text-only"]
tools = false
images = false
audio = false
structured_output = false
streaming = true
```

能力声明按最终上游 ID 匹配，只筛选备用目标。设为 `false` 时跳过需要该能力的请求，`true` 或省略时允许尝试。代理不会根据目录自动推断能力，也不会删除工具或媒体来强行切换。

| 字段 | 触发筛选的请求 |
|---|---|
| `tools` | 非空工具或函数列表、指定调用选择、历史工具调用或工具结果 |
| `images` | 消息含 `image_url`、`input_image` 或 `image` 块 |
| `audio` | 音频块、消息的 `audio` 字段或 `modalities` 请求音频 |
| `structured_output` | `response_format.type` 为 `json_object` 或 `json_schema` |
| `streaming` | `stream = true` |

上述配置下，带工具的请求在主模型返回可切换的 503 后，直接尝试 `vendor/agent`。被跳过的目标不消耗令牌或重试预算。已缓存退役或所有活跃密钥均对其熔断的备用目标也会跳过。各目标独立按原始请求预算和自身上限限制输出。没有合适目标时，不启用备用响应头时限，保留主模型的容量错误。调低并发上限时，现有请求继续运行并占用名额，只有在途数低于新上限时才允许新的请求进入。

## 监控面板

启动代理后访问 [http://127.0.0.1:8888/dashboard](http://127.0.0.1:8888/dashboard)。内置页面无需额外服务，每 5 秒刷新，支持暂停和查看最近 1、5 或 10 分钟。指标包括请求量、成功率、平均响应耗时、模型切换、密钥状态和配置版本。图表保存在进程内存中，重启后清空。

HTTP 成功率按收到的响应状态计算。面板的「流式回答」对应 `/dashboard/api` 的 `stats.sse`，每条 2xx SSE 流结束或释放时计一次。收到 `data: [DONE]` 为 `completed`，包括仅有工具调用的流。流内非空 `error`、`type: error` 或 `event: error` 优先记为 `upstream_error`。缺少标记且自然结束为 `unconfirmed`，未收到标记就取消、超时或读错为 `interrupted`。结束标记只确认协议结束，无法证明答案正确或工具参数有效。

点击目标可查看最近十分钟的分位数、错误和切换原因，数据位于 `/dashboard/api` 的 `models` 字段。退役或降级会提示相关路由。分位数使用固定桶上界，小于 20 个样本不展示 P95，详见[观测口径](nvidia-roadmap.md)。

监控数据接口优先使用 `auth.admin_token`，没有管理令牌且开启前置鉴权时使用 `auth.bearer_token`。两者均未配置时，仅回环监听且从本机回环地址访问才可读取数据。页面不把令牌写入浏览器存储。

## 配置

加载顺序从高到低为进程中的 `NVIDIA_*` 覆盖项、启动时从 `.env` 补充的环境变量、TOML 文件、代码默认值。默认读取当前目录的 `config.toml`，也可用 `NVIDIA_CONFIG_PATH` 选择其他文件。指定路径后文件必须可读。省略默认文件时可只设置 `NVIDIA_KEYS`，此时没有 `my-chat` 别名，客户端须直接填真实模型 ID。

常用环境变量包括 `NVIDIA_KEYS`、`NVIDIA_LISTEN_ADDR`、`NVIDIA_BASE_URL`、`NVIDIA_AUTH_ENABLED`、`NVIDIA_AUTH_BEARER_TOKEN`、`NVIDIA_AUTH_ADMIN_TOKEN`、`NVIDIA_REQUEST_TIMEOUT_SECONDS`、`NVIDIA_RATE_LIMITER_TOKEN_WAIT_MS` 和 `NVIDIA_RETRY_MAX_RETRIES`。模型别名和备用链写在 TOML 里，可覆盖的其他字段见 [Config::apply_env_overrides](../src/config.rs)。未识别的 TOML 配置字段会阻止启动或热加载，错误提示包含行号。自由命名的模型表仍需核对模型 ID。

### 顶层字段

| 字段 | 说明 | 默认值 |
|---|---|---|
| `listen_addr` | 监听地址 | `127.0.0.1:8888` |
| `base_url` | NVIDIA API base URL | `https://integrate.api.nvidia.com` |
| `keys` | NVIDIA API key 列表 | 必填（或 `NVIDIA_KEYS` 环境变量） |
| `request_timeout_seconds` | 从模型排队至响应交付的总预算，含重试。也限制非流式响应交付后每次读取的空闲时间。0 关闭 | `600` |
| `request_timeout_streaming_seconds` | 流式请求的响应准备预算与后续每次读空闲时限，0 继承主超时 | `0` |
| `max_tokens_max` | `max_tokens` 校验上限；超过则丢弃该字段 | `100_000` |
| `retry_on_empty_shell` | 对 NVIDIA 空壳软失败（200 带 `choices:[]`、`usage:null`）做重试 | `true` |
| `empty_shell_retry_max_tokens` | 空壳重试时钳到的 `max_tokens` | `8192` |
| `empty_shell_retry_attempts` | 空壳重试次数（0 = 不重试） | `2` |
| `empty_shell_probe_before_retry` | 空壳重试前先探测 `/v1/models` | `true` |
| `empty_shell_retry_backoff_base_ms` | 空壳重试间指数 backoff 的基线延迟 | `500` |
| `empty_shell_retry_backoff_max_ms` | 单次空壳重试 backoff 睡眠上限 | `5000` |
| `empty_shell_pre_clamp_max_tokens` | per-model `max_tokens` 上限，在*第一次*上游调用（含流式）时钳住 | `{"z-ai/glm-5.2": 8192}` |
| `empty_shell_no_retry_prompt_tokens` | 估算 prompt 达到此值的空壳不再重试，直接 502（0 取消该阈值） | `90000` |
| `request_max_prompt_tokens` | 估算提示达到此值返回 413，0 关闭 | `0` |
| `request_max_prompt_tokens_per_model` | 按别名、目标名、全局值的顺序取首个配置，显式 0 表示不限 | `{}` |
| `request_body_max_bytes` | 请求体字节上限，含分块上传 | `33554432` |
| `circuit_breaker_threshold` | 空壳、503、504 和候选模型响应头超时的熔断阈值，0 关闭 | `3` |
| `circuit_breaker_per_model` | 断路器按 (key, model) 维度而非全局 per key 统计 | `true` |
| `retry_on_503` | 对 503（Worker resource exhausted）换另一个 key 重试 | `true` |
| `probe_before_503_retry` | 503 重试前先探测 `/v1/models` | `true` |
| `retry_on_500` | 对 500 `Failed to generate completions` 换另一个 key 重试 | `true` |
| `concurrency_limit_per_model` | per-model 最大并发上游请求数；默认空（无限制） | `{}` |
| `concurrency_queue_timeout_ms` | 等并发槽位的最长时间（超时回 503 带 `Retry-After`） | `5000` |
| `upstream_connect_timeout_secs` | 上游连接超时 | `5` |
| `upstream_pool_idle_timeout_secs` | 上游连接池空闲超时 | `90` |
| `retry_jitter_ms` | 重试抖动，叠加到指数 backoff 之上 | `100` |
| `est_image_token_cost` | prompt 大小估算里每个 `image_url` block 的固定 token 成本（URL 与内联 base64 同价） | `1500` |
| `est_audio_token_per_kb` | 每个 `input_audio` block 里每 KiB base64 的 token 成本 | `16` |
| `est_audio_token_cap` | 每个 audio block 估算值的硬上限 | `10000` |
| `est_unknown_part_token_cap` | 任何未识别 content-block 类型序列化长度的上限 | `2000` |
| `inject_stream_usage` | 向流式 chat 注入 `stream_options.include_usage: true` | `true` |
| `synthesize_empty_choices` | 上游返回 2xx 非 SSE 且 `choices:[]` 时合成一个占位 choice | `true` |
| `allow_local_base_url` | 允许 `base_url` 指向回环/localhost（仅用于测试） | `false` |
| `auth` | 前置 + 管理 API 鉴权配置（见下） | 关闭 |
| `network_breaker_threshold` | 跨密钥网络异常熔断阈值 | `5` |
| `network_breaker_window_secs` | 网络熔断窗口秒数 | `30` |
| `model_capabilities` | 按真实 ID 声明备用目标能力，支持热加载 | `{}` |
| `model_fallbacks` | 上游主模型 ID 到备用列表 | `{}` |
| `alias_fallback_timeout_seconds` | 按已有别名设置主模型切换窗口 | `{}` |
| `slow_model` | [连续慢响应后暂避并自动恢复](#慢模型暂避与自动恢复) | 关闭 |
| `scheduled_probe` | [轮流检查指定模型](#定时体检)，消耗推理额度 | 关闭 |
| `model_header_timeout_seconds` | 按上游 ID 覆盖响应头时限。支持热加载，含最后一个目标，显式 0 关闭该额外时限 | `{}` |
| `model_fallback_timeout_seconds` | 有备用和剩余重试预算时等待响应头的秒数 | `0` |
| `model_aliases` | 客户端可见模型名 → NVIDIA 适用模型 id 的映射 | 空 |

### `[rate_limiter]`

| 字段 | 说明 |
|---|---|
| `qps_per_key` | 每个 key 每秒查询数，默认 0.65，0 关闭 |
| `burst` | token 桶容量，默认 8 |
| `token_wait_ms` | 在一个 key 的 token 桶上最多等多少毫秒，超时尝试其他 key，0 表示立即尝试 |
| `qps_total` | 同一代理进程内所有密钥的合计每秒速率，默认 0 关闭 |
| `burst_total` | 总桶突发容量，默认 8 |
| `groups` | 可选的命名分组，各组有独立的补充速率和突发容量 |

### 共享限速

下面的示例假设至少有两把密钥。数字仅用于说明，请根据真实额度设置。使用示例文件时将参数合并进已有的 `[rate_limiter]`。

```toml
[rate_limiter]
qps_total = 1.0
burst_total = 3
token_wait_ms = 200

[rate_limiter.groups.team]
key_indices = [1, 2]
qps = 0.5
burst = 2
```

- 总桶和组桶可以单独开启。环境变量 `NVIDIA_RATE_LIMITER_QPS_TOTAL` 和 `NVIDIA_RATE_LIMITER_BURST_TOTAL` 可覆盖总桶设置。组内速率和突发容量都必须为正。
- 序号按 `NVIDIA_KEYS` 覆盖后的完整密钥列表从 1 开始。同一位置只能加入一组。启用分组时密钥必须唯一。替换或重排密钥时请同步核对分组。未分组的密钥和管理接口临时新增的列表外密钥仍受总桶和单钥桶限制。
- 请求取得模型并发槽后才尝试扣费。单钥、组和总桶必须同时满足才会扣除令牌。重试也要扣费。组额度不足可尝试其他候选，受换钥预算限制。共享限额不足时代理返回本地 429、`shared_rate_limit` 和 `Retry-After`，不会给健康密钥增加冷却。
- 调整速率、容量和分组定义需要重启。热加载密钥清单会按序号重新绑定，不重置共享余额。代理只统计本实例代理转发的请求，不协调其他实例、独立体检或健康探测。

### `[cooldown]`

| 字段 | 说明 |
|---|---|
| `base_seconds` | 基础冷却时长，默认 60 秒 |
| `max_seconds` | 本地冷却上限及禁用时长，默认 600 秒。401、403、429 和 5xx 明确给出的更长 Retry-After 优先，超出本地时钟表示范围时告警并隔离 100 年 |
| `scan_interval_seconds` | `cool_down_task` 扫描"冷却是否到期"的独立周期（0 = 回退到 `health_check.interval_seconds`） |

### `[health_check]`

| 字段 | 说明 |
|---|---|
| `interval_seconds` | 坏 key 恢复检查间隔 |
| `timeout_seconds` | 探测超时 |
| `max_consecutive_failures` | 恢复探测连续多少次 401 后将密钥标为过期 |

### `[observability]`

| 字段 | 说明 |
|---|---|
| `enable_metrics` | 是否启用 Prometheus 指标 endpoint |
| `metrics_path` | 指标暴露路径（默认 `/metrics`） |
| `log_level` | tracing 日志级别（也可用 `RUST_LOG` 覆盖） |

### `[retry]`

| 字段 | 说明 | 默认值 |
|---|---|---|
| `max_retries` | 所有类型合计的额外尝试次数 | `3` |
| `backoff_base_ms` | 首次 backoff 毫秒数 | `200` |
| `backoff_max_ms` | 单次 backoff 上限毫秒数 | `2000` |
| `auth_fail_threshold` | 连续认证失败多少次后禁用 key | `3` |
| `max_key_switches` | 单个请求在 token 饥饿时最多切几次 key（与 `max_retries` 解耦） | `3` |

### `[auth]`

| 字段 | 说明 | 默认值 |
|---|---|---|
| `enabled` | 是否要求 client 在 `/v1/*` 上带 `Authorization: Bearer <bearer_token>` | `false` |
| `allow_unauthenticated_public` | 非回环地址上显式允许未鉴权访问 | `false` |
| `bearer_token` | client 的 bearer token（也用 `NVIDIA_AUTH_BEARER_TOKEN`） | 空 |
| `admin_token` | 保护 `/admin/*` 的 token；为空时管理 API 完全禁用 | 空 |

## 配置校验与重试

`--validate` 只执行本地配置加载和校验。`--explain-route` 无需密钥，按静态配置预览候选顺序。退出码 0 表示成功，1 表示校验或检查未通过，2 表示命令行选项错误。

`--check-config` 读取模型目录。加 `--probe` 后，默认使用第一把密钥对每个不同目标发一次短对话，最多生成 128 个 token，单次超时 120 秒。没有配置任何目标时，请使用 `--model` 显式指定。推理检查成功要求目录可读取、所选检查全部通过。目录返回 429 或带有 `Retry-After` 时暂停本轮推理。计划中的检查有任何一项未发送，CLI 返回退出码 1。命令不启动监听、不修改配置。详见[体检选项、预算和 JSON 报告](nvidia-roadmap.md)。

`retry.max_retries` 不含首次调用。空壳重试还受 `empty_shell_retry_attempts` 限制。网络错误、可重试的认证错误、500、503 和空壳共用重试预算。429 触发密钥冷却，明确的 410 会让同目标聊天请求在 300 秒内快速失败。未配置备用列表时只使用原模型。已交付的流中断后不重放。

## 请求规范化

代理对聊天请求进行兼容处理。可转换的 `max_tokens` 会转为整数，非法值或超过 `max_tokens_max` 的值会被移除。`reasoning_effort` 支持 `low`、`medium`、`high`，布尔值 true 转为 `high`。合法 JSON 可能被重新序列化。提示估算包含消息、工具定义、历史调用和多模态内容。估算可能偏离上游实际用量。

## 指标

`observability.enable_metrics` 为 `true` 时，Prometheus 指标暴露在 `observability.metrics_path`（默认 `/metrics`）。代理最多为 256 个符合配置白名单且不超过 64 字节的模型保留独立标签，按首次使用分配。其余合并到 `_unknown`。热加载共用这一预算，重启后重置。

| 指标 | 说明 |
|---|---|
| `proxy_requests_total` | 进入转发处理器的请求数，排除鉴权和请求体读取阶段的拒绝 |
| `proxy_requests_success_total` | 2xx 请求数 |
| `proxy_requests_errors_total` | 处理器返回的非 2xx 请求数，含提示估算超限 |
| `proxy_request_duration_seconds` | 代理准备响应的耗时 |
| `proxy_queue_seconds{model}` | 等待并发槽位的耗时 |
| `proxy_headers_seconds{model}` | 上游响应头延迟 |
| `proxy_first_text_seconds{model}` | SSE 首个可见正文延迟，忽略推理片段 |
| `proxy_sse_outcomes_total{outcome}` | 流式回答结束状态，分类见[监控面板](#监控面板) |
| `proxy_body_duration_seconds{outcome}` | 请求开始至响应体结束，区分完成、读错、空闲超时和取消 |
| `proxy_model_failovers_total` | 转入备用模型次数 |
| `proxy_config_reloads_total{outcome}` | 生效、无效、文件不可读或需重启的配置事件 |
| `proxy_failure_log_dropped_total` | 队列溢出或写盘失败丢失的记录数 |
| `proxy_tokens_input_total` | 累计输入 token 数（prompt tokens） |
| `proxy_tokens_output_total` | 累计输出 token 数（completion tokens） |
| `proxy_tokens_total` | 累计总 token 数（prompt + completion），从流式 + 缓冲响应里真实 `usage` 对象统计 |
| `proxy_retry_attempt_failures_total` | 经内部重试的 per-attempt 上游失败数（对 client 不可见） |
| `proxy_key_active` | 活跃 key 数量（gauge） |
| `proxy_key_cooldown` | 冷却中的 key 数量（gauge） |
| `proxy_key_disabled` | 被禁用的 key 数量（gauge） |
| `proxy_key_switch_token_starvation_total` | 当前 key 的 token 桶饿空后切到另一个 key 的总次数 |
| `proxy_key_403_auth_cooldown_total` | 因 403 `Authorization failed` 触发的冷却总次数 |
| `proxy_circuit_breaker_triggered_total` | per-(key,model) 断路器触发的总次数 |
| `proxy_empty_shell_total` | 上游空壳及其重试结果，按 outcome 区分 |
| `proxy_empty_shell_retry_attempts_total` | 空壳重试尝试总次数 |
| `proxy_prompt_rejected_total` | 代理侧 prompt 拒绝总数（413 prompt-token 超硬上限） |
| `proxy_concurrency_current{model="..."}` | 当前每模型在途并发数（gauge） |
| `proxy_concurrency_acquire_total{model="..."}` | 每模型并发槽位获取总次数 |
| `proxy_network_errors_total` | 网络层错误总次数 |

## 日志与可观测性

主日志按 `RUST_LOG` 或 `observability.log_level` 过滤。请求指纹保留白名单参数、角色、长度估算与内容块计数。失败日志默认省略 `detail`、`body_excerpt` 和 `body_summary`，仍含模型名、请求路径、掩码密钥等元数据。请限制文件访问。单个后台线程写入 JSONL，队列最多容纳 1024 条，满时丢弃新记录并计数。正常关停最多等待 2 秒排空。

| env var | 作用 |
|---|---|
| `FAILURE_LOG_INCLUDE_DETAILS` | 仅值为 `1` 时写入诊断详情、上游错误节选和请求摘要，可能包括账号信息和上游回显 |
| `FAILURE_LOG_PATH` | 文件路径，默认 `./failure.log` |
| `FAILURE_LOG_MAX_BYTES` | 下一行将超过设定字节数时轮转，单条记录不拆分。默认 0，关闭轮转 |
| `FAILURE_LOG_MAX_ARCHIVES` | 每次轮转后最多保留的归档份数，默认 0，不自动清理 |
| `FAILURE_LOG_DISABLE` | 设了就完全跳过写入（CI / 测试用） |

例如同时设置 `FAILURE_LOG_MAX_BYTES=10485760` 和 `FAILURE_LOG_MAX_ARCHIVES=5`，正常轮转时保留一个当前文件和最近五份归档。清理范围仅限同目录下以日志文件名加 `.archive-` 和 20 位数字命名的普通文件。旧版秒级归档和其他文件需自行管理。每个进程应使用独立的日志路径。

## API 端点

| 方法 | 路径 | 鉴权 | 说明 |
|---|---|---|---|
| GET | `{metrics_path}` | 前置 | Prometheus 指标，默认 `/metrics` |
| GET | `/dashboard` | 无 | 只读面板静态页面 |
| GET | `/dashboard/api` | 管理令牌优先 | 无密钥内容的监控快照 |
| GET | `/live` | 无 | 进程存活返回 204 |
| GET | `/health` | 无 | 启动探测完成且缓存中有活跃密钥返回 204，否则 503 |
| * | `/v1/*` | 前置 | 兼容转发，保留原始查询参数。模型目录由本地缓存处理。暂不支持 `/v1/messages` 与 `/v1/responses` |
| GET | `/admin/keys` | admin | 列出每个 key 的状态（脱敏）与实时统计 |
| POST | `/admin/keys` | admin | 请求体为 JSON 字符串数组或 `{"keys":[...]}`，返回三个脱敏列表 |
| DELETE | `/admin/keys` | admin | 请求体 `{"key":"…"}`，不存在返回 404 |

\* 前置鉴权仅在 `[auth].enabled = true` 时生效。`[auth].admin_token` 未设时管理 API 完全禁用（404）。

管理请求使用 `Authorization: Bearer <admin_token>`。新增响应按 `added`、`already_present`、`invalid` 分类，列表值均为掩码。删除时在 JSON 中提交密钥原值，请勿写在 URL 里。管理变更仅在内存中生效，重启或显式更新配置密钥清单后以配置为准。

`GET /v1/models` 优先返回上游目录，目录不可用时可回退到本地别名。正常返回的上游列表不保证含有 `my-chat`，需要时请在客户端手工填写别名。
