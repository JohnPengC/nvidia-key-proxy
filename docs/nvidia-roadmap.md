# NVIDIA 兼容性与路由验证

[快速开始](../README.md) · [配置参考](reference.md) · [故障排查](README.zh-CN.md)

先用离线预览判断请求可能走哪条路，再决定是否花费推理额度。运行时只使用用户配置和当前状态。体检结果、延迟建议都不会自动改写 TOML。下文的命令使用发布版二进制。

## 1. 不联网预览路由

即使还没有密钥，也可以在仓库根目录运行。

```bash
NVIDIA_CONFIG_PATH=config.toml.example ./target/release/nvidia-key-proxy \
  --explain-route my-chat --requires tools,streaming --prompt-tokens 12000
```

要验证故障转移，把下面的独立示例保存为 `demo-route.toml`。将上面的文件名替换为这个文件，模型参数改为 `demo-chat`。这些是虚构的演示 ID。

```toml
[model_aliases]
demo-chat = "demo/main"

[model_fallbacks]
"demo/main" = ["demo/text", "demo/agent"]

[model_capabilities."demo/text"]
tools = false

[model_header_timeout_seconds]
"demo/main" = 90

[request_max_prompt_tokens_per_model]
"demo/agent" = 14000
```

- 需要工具时，`order=demo/main -> demo/agent`，文本候选显示 `skip=tools`。去掉 `--requires` 可比较纯文本路由。
- 输入估算达到 14,000 时，工具候选显示 `skip=prompt_limit`。主模型若达到自身的上限，会在转发前拒绝请求，预览顺序为空并返回退出码 1。
- `--requires` 接受逗号分隔的 `tools,images,audio,structured_output,streaming`。不填 `--prompt-tokens` 时不判断长度。预览不会读取真实对话。
- `--json` 输出结构化计划。每个目标显示首个排除原因，候选顺序包含所有兼容目标。`within_attempt_budget` 假设每个前序目标各发一次推理。运行时重试也占预算，跳过退役缓存不计推理次数。
- `header_timeout_seconds` 是该目标的额外响应头时限，0 表示只受总时限约束。静态预览不预测密钥可用性、熔断、退役和实时排队。

## 2. 按需体检

下列命令需要真实配置和凭据。第一条只查询目录。第二条直接向指定目标发送两次真实推理，不经故障转移。第三条对主备模型按真实 ID 去重，计划超过四次时会在联网前退出。

```bash
./target/release/nvidia-key-proxy --check-config

./target/release/nvidia-key-proxy --check-config --probe \
  --model my-chat --checks stream,tools --max-probe-requests 2

./target/release/nvidia-key-proxy --check-config --probe \
  --checks json,schema --max-probe-requests 4 \
  --probe-timeout-seconds 180 --json > nvidia-probe.local.json
```

| 检查项 | 检查内容 | 每次请求的输出上限 |
|---|---|---|
| `text` | 默认短对话，检查返回非空正文 | 128 |
| `stream` | 请求中文“你好”，检查真实正文与 `[DONE]`，忽略推理片段 | 512 |
| `tools` | 要求调用一次 echo，按索引重组 SSE 增量并校验函数名、固定参数与终止标记，不执行函数 | 512 |
| `json` | 请求 JSON 对象，检查固定整数字段和值 | 512 |
| `schema` | 请求严格 JSON Schema，检查完整对象是否符合本次约束 | 512 |
| `long` | 显式开启才会发送约三万字符的合成文本，验证首尾标记的顺序 | 512 |

默认按顺序使用第一把密钥。用 `--key-index 2` 指定第二把。每个目标每项检查只发一次。默认超时 120 秒，单次响应体最多读取 2 MiB。输入同样占用额度，`--max-probe-requests` 只约束 POST 次数。关闭代理服务也能独立体检，单独启动的体检进程不共享服务的令牌桶。

真实检查不会回放用户聊天。手工分享报告前请检查模型 ID 和别名。结果不包含凭据、响应原文或工具参数。建议按模型和检查项对比以下字段。

| 字段 | 如何使用 |
|---|---|
| `catalog` | `listed` 仅说明模型在目录中。当前密钥的实际可用性看推理结果 |
| `result`、`capability` | 只有样本通过时标为 `verified`。其余为 `unknown`，可以通过结果码区分限流、模型异常、格式不符或未执行 |
| `failure_stage` | 连接阶段 `connect`、响应头到达前 `before_headers` 或读取正文期间 `body`。仅网络或超时失败时提供 |
| `headers_ms`、`first_text_ms`、`first_tool_ms`、`elapsed_ms` | 分别看等待响应头、正文、工具调用与整次检查的时间。工具流可能没有正文 |
| `usage`、`estimated_prompt_tokens` | 对比上游实际报告和本地粗估。没有 usage 时无法据此确定实际用量 |
| `planned_requests`、`sent_requests` | 比较计划和实际发起的推理数。认证异常、429 或明确等待指令会停止该密钥后续检查。退役、404 或降级只跳过该目标剩余检查 |

单个样本不能证明所有工具、所有 Schema 或模型的最大上下文长度。图片和音频目前使用手动声明，体检不发送媒体。将确认不适用的能力设置为 `false`，详见[备用筛选](reference.md#按请求筛选备用模型)。

## 3. 比较模型的实际表现

打开 [本机面板](http://127.0.0.1:8888/dashboard)，点击主模型或备用模型查看[模型详情](images/model-health.png)。来自代理的实时观测按五秒分桶，保留最近十分钟。独立体检不会写进面板。

- 响应头、首段正文、首个工具片段和整段流都从该次上游发送起计时，分位数取桶上界。超过 600 秒的分位数留空。各项少于 20 个样本时不显示 P95。
- 面板建议按响应头 P95 的 1.2 倍向上取整到秒，仅供参考。未收到响应头的请求不会进入该分布。应同时查看超时、切换原因与总时限，为备用请求留出时间。
- 明确退役时显示剩余缓存时间和受影响的路由。明确降级时显示提示，下一次收到成功响应头或观测记录过期后清除。HTTP 2xx 后仍需查看流内错误和未确认结束。
- 可以在 `[model_header_timeout_seconds]` 按真实 ID 覆盖等待窗口。多把密钥共享配额时使用[总限速和分组限速](reference.md#共享限速)。

## 4. 离线复测

```bash
cargo test --locked --test compatibility
cargo test --locked --lib catalog::probe
python3 scripts/demo.py
```

[协议样本](../tests/fixtures/nvidia/)只包含合成输入。测试覆盖整块和逐字节 SSE、工具参数分片、usage 尾帧、流内错误、缺少结束标记、账号不可见、普通 404、退役以及限流。新增上游差异时先在本地合成最小样本，禁止提交真实对话、账号标识或授权头。
