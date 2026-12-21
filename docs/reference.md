# 配置与接口参考

[快速开始](../README.md#快速开始) · [升级](migration.md) · [排障](README.zh-CN.md)

默认读取当前目录的 `config.toml`，可用 `NVIDIA_CONFIG_PATH` 指定其他文件。配置按默认值、文件、环境变量的顺序覆盖。可在没有默认文件时单独设置 `NVIDIA_KEYS`。指定路径后文件必须存在。配置解析会拒绝未知字段，错误信息不回显配置正文。

## 最小配置

```toml
keys = ["替换为自己的 NVIDIA API Key"]
```

以下均为可选项。所有顶层字段放在第一个 TOML 表之前。示例和默认值仅用于说明本地行为，实际限额以获准使用的额度为准。

| 顶层字段 | 默认值 | 作用 |
|---|---|---|
| `listen_addr` | `127.0.0.1:8888` | 监听 IP 和端口 |
| `base_url` | `https://integrate.api.nvidia.com` | 上游根地址，不含 `/v1`、凭据、查询或片段 |
| `allow_local_base_url` | false | 仅在回环模拟时启用 |
| `request_body_max_bytes` | 33554432 | 超出后本地返回 413 |
| `max_concurrency`、`max_concurrency_per_key` | 0 | 总并发和每把密钥的并发上限。0 不设限，饱和返回 503 |
| `inject_stream_usage` | true | SSE 请求未指定时添加 `stream_options.include_usage` |
| `upstream_pool_idle_timeout_secs` | 90 | HTTP 连接池的空闲时间 |
| `retry_jitter_ms` | 100 | 退避的随机附加毫秒数 |
| `network_breaker_threshold`、`network_breaker_window_secs` | 5、30 | 连续连接失败触发短时全局保护。阈值 0 关闭 |

## 超时

```toml
[timeout]
connect_seconds = 10
response_headers_seconds = 30
first_content_seconds = 60
stream_idle_seconds = 90
request_seconds = 300
```

单位为秒，取值 1 至 86400。连接耗时计入本次响应头时限。收到 SSE 响应头后另计首段时限。正文、推理、工具调用等有效增量均可开始交付。注释心跳、空角色和单独的用量数据不能重置计时。首段之前最多缓冲 2 MiB，超过返回 502。首段超时返回 504。交付后超过空闲或总时限会中断流，客户端应检查结束标志。

总时限自代理处理已接收的请求开始，所有内部尝试、退避和流读取共享。客户端另发的请求单独计时。普通 JSON 请求不使用 SSE 首段时限。

## 共享限速

```toml
[rate_limiter]
qps_per_key = 0.65
burst = 8
token_wait_ms = 200
qps_total = 0
burst_total = 8

[rate_limiter.groups.team]
key_indices = [1, 2]
qps = 0.5
burst = 1
```

前一个表列出默认值。第二个表仅适用于前两把密钥共用额度的例子。下标从 1 开始，每把密钥最多属于一个组，组名可自定。调整顺序时检查下标。未分组的密钥按独立额度处理。每个进程单独计数，不能作为跨实例配额控制。

每次上游尝试同时检查单钥、分组、全局令牌桶。单钥和总桶分别可通过 QPS 设为 0 关闭。总额度不足不尝试其他密钥。共享限额不足时返回 429 和 `Retry-After`。单钥令牌不足时可在 `retry.max_key_switches` 范围内另选密钥，不消耗上游尝试次数。

## 重试和冷却

```toml
[retry]
max_retries = 2
retry_transient = false
max_key_switches = 2
auth_fail_threshold = 3
backoff_base_ms = 200
backoff_max_ms = 2000

[cooldown]
base_seconds = 60
max_seconds = 600
scan_interval_seconds = 5

[health_check]
interval_seconds = 30
timeout_seconds = 5
max_consecutive_failures = 3
```

`max_retries` 不含首次调用，设为 0 可关闭重试。默认仅 429 和不带 `Retry-After` 的 401 可换钥，最多三次上游尝试，不能切换模型。没有其他候选时保留原错误。下表适用于 Chat Completions，已提交的流永不重放。

| 上游结果 | 处理 |
|---|---|
| 429 | 冷却当前密钥和共享组，优先使用明确的 `Retry-After`，即使长于本地上限。无其他可用密钥时返回原限流错误 |
| 401 | 未指定等待时间时记录认证失败，尝试其他密钥。达到阈值暂时禁用，后台检查恢复。连续探测 401 可标记过期 |
| 403 | 冷却并返回错误，不自动换钥 |
| 400、404、422 | 返回错误，不重放 |
| 410 | 对相同模型的聊天请求缓存退役结果 300 秒 |
| 500、502 | 默认直接返回。有等待提示时按提示冷却密钥 |
| 503、504 | 直接返回。带等待提示的服务端错误冷却当前密钥 |
| 连接或传输错误 | 默认直接返回。只有连接失败计入全局熔断 |
| 超时、提前断连、响应体读取失败 | 不重试。流已开始时直接结束传输 |
| 可识别的非流式空 `choices` | 返回 502。大响应在前 64 KiB 之后转为透传 |

`retry_transient` 默认为 `false`，支持热加载和环境变量 `NVIDIA_RETRY_TRANSIENT`。显式开启后，仅首次尝试遇到 5 秒内的非超时连接失败，或不带 `Retry-After` 的 HTTP 500、502，才会退避后再试一次。该次尝试占用 `max_retries`，设为 0 时即使开启也不重试。500 或 502 可能发生在上游已开始推理之后，开启前需考虑额外等待和重复用量。

## 热加载与凭据

程序每秒读取配置，两次内容一致后应用。可热更 `keys`、`retry`、`retry_jitter_ms`、`inject_stream_usage`、`rate_limiter.token_wait_ms` 及除连接时限外的 `timeout` 字段。修改其余设置需重启。无效配置保留上一版，面板显示 `invalid`、`unreadable` 或 `restart_required`。已有请求沿用原快照，移除的密钥不再参与新调度。

环境变量包括 `NVIDIA_KEYS`、`NVIDIA_LISTEN_ADDR`、`NVIDIA_BASE_URL`、`NVIDIA_AUTH_ENABLED`、`NVIDIA_AUTH_BEARER_TOKEN` 和 `NVIDIA_AUTH_ADMIN_TOKEN`。更改启动环境后需重启。完整覆盖列表见 [config.rs](../src/config.rs)。

## 访问控制与接口

默认只监听本机。对外部署请开启 `[auth]` 的 `enabled = true` 并设置 `bearer_token`。可独立设置 `admin_token`。非回环监听如选择 `auth.allow_unauthenticated_public = true`，须自行提供访问控制。详见[安全说明](../SECURITY.md)。

| 接口 | 用途 |
|---|---|
| `GET /live`、`GET /health` | 存活和就绪检查，就绪返回 204 |
| `GET /v1/models` | 上游公开模型目录，缓存 300 秒 |
| `POST /v1/chat/completions` | JSON 和 SSE |
| `GET /dashboard`、`GET /dashboard/api` | 页面与只读数据。数据优先使用管理令牌，其次使用已启用的客户端令牌，无鉴权时仅限本机 |
| `GET /admin/keys` | 脱敏快照，未设置管理令牌时关闭 |
| `POST /admin/keys`、`DELETE /admin/keys` | 使用管理令牌，在 JSON 正文用 `keys` 数组添加、用 `key` 删除。只改内存，持久变更请写配置 |

`[observability]` 下的 `log_level` 默认是 `info`。面板按进程累计统计，重启后清零。429 按上游响应计数，重试成功的请求也可能产生 429。Token 仅计入上游返回的 `usage`，缺少总数时累加输入和输出。平均首段正文耗时仅包含观测到正文的样本。
