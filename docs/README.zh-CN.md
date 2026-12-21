# 使用与运维指南

[快速开始](../README.md#快速开始) · [配置参考](reference.md) · [安全说明](../SECURITY.md)

## 切换模型前

先按[快速开始](../README.md#快速开始)构建程序。指定独立测试配置，保留现有别名，先为候选模型加一个临时别名。配置和凭据留在本机。

```bash
export NVIDIA_CONFIG_PATH="$PWD/config.toml"
./target/release/nvidia-key-proxy --check-config
./target/release/nvidia-key-proxy --check-config --probe
```

第一条检查命令只查询目录。第二条按不同目标依次进行真实对话，使用第一把密钥，每个目标最多生成 128 个 token。它不会测完所有密钥，且需要实际推理额度。目录中的 `listed` 仅说明发现了模型。确认 `probe=ok` 后，再按应用需要验证中文长上下文、SSE 结束事件及工具调用参数。迁移时检查原别名的提示上限和并发设置。在面板确认配置版本更新。

使用示例配置时，`my-chat` 和 `my-reasoning` 先请求 GLM，`qwen-fast` 直接请求 Qwen。按[备用配置](../README.md#启用备用模型)启用两张表后，前两个别名分别等待主模型响应头 30 秒和 180 秒。已有配置可在现有 `[model_aliases]` 表中加入 `"qwen-fast" = "qwen/qwen4-35b-a3b"`，保留原来的别名与备用链。用 `--explain-route qwen-fast` 检查实际路由。

用 `--explain-route my-chat --requires tools,streaming` 预览候选顺序。要检测特定模型，使用 `--check-config --probe --model my-chat --checks stream,tools --max-probe-requests 2 --json`，详见[兼容性与路由验证](nvidia-roadmap.md)。

## 运行时排查

| 现象 | 建议 |
|---|---|
| `/live` 返回 204，`/health` 返回 503 | 检查启动探测是否结束及是否有活跃密钥。状态缓存可能落后一个扫描周期 |
| `retired` 或 HTTP 410 | 修改目标模型。相同目标的其他别名也受影响 |
| `not_found_for_key`、`unauthorized` | 核查第一把密钥的账号权限和有效期 |
| `degraded`、`rate_limited`、`timeout` | 先检查上游服务状态、等待时间及超时配置。避免立即重试整池 |
| 429 且类型为 `shared_rate_limit` | 本地额度不足。核对总桶、分组和 `Retry-After`，无需更换密钥 |
| 413 | 检查请求字节数和估算提示上限，尤其是工具定义或历史调用 |
| 502、503、504 | 分别排查上游断连或空壳、排队或可用密钥不足、响应准备超时。优先遵守 Retry-After |
| 首包慢 | 比较队列、响应头及首个正文字段的耗时，客户端首包超时应覆盖服务等待时间 |
| 200 但流中断 | 查看 `proxy_body_duration_seconds_count` 的 `idle_timeout`、`cancelled`、`read_error`，确认工具调用是否执行后再决定是否重试 |

`/live` 和 `/health` 均不会调用推理接口。开启前置鉴权后，采集指标需提供代理的 Bearer token。管理接口单独使用 admin token。排查流中断时查看 [SSE 结束状态](reference.md#监控面板)。失败日志默认省略上游错误节选。设置 `FAILURE_LOG_MAX_BYTES` 开启轮转，设置 `FAILURE_LOG_MAX_ARCHIVES` 限制[归档数量](reference.md#日志与可观测性)。

## 热加载范围

进程按启动时的 `NVIDIA_CONFIG_PATH` 或默认 `config.toml` 监视文件。写入时建议先完成临时文件，再原子替换。配置解析仍遵循启动时的环境变量覆盖规则，进程不会重新读取外部 Shell 的环境或刷新 `.env`。

| 变更 | 生效方式 |
|---|---|
| `keys`、`model_aliases`、`model_fallbacks`、`model_capabilities`、`model_fallback_timeout_seconds` | 自动加载 |
| `alias_fallback_timeout_seconds`、`slow_model`、`scheduled_probe` | 自动加载。变更体检计划或密钥清单会清空旧的定时体检结果，并重新等待首次间隔 |
| 请求及流式超时、`model_header_timeout_seconds`、`retry`、重试开关和退避、`rate_limiter.token_wait_ms` | 自动加载 |
| 模型并发、排队超时、输入与输出 token 上限、估算成本、空壳策略、流式 usage 注入 | 自动加载 |
| 监听、鉴权、上游 URL 与连接池、请求体字节上限、观测设置、限流速率、分组及桶容量、健康检查、冷却及熔断阈值 | 重启 |

若一次保存同时包含两类变更，面板显示需要重启，整个旧版本继续运行。撤回需重启的部分即可恢复热加载。文件被删除、无法读取、TOML 损坏或未通过校验时也会保留旧版本。不会为每次修改自动调用 NVIDIA 推理。

显式变更密钥列表时，生效的完整清单会替代运行时增删的结果。保留密钥继续使用原有令牌桶、冷却和熔断状态。仅调整其他字段不会覆盖管理接口的临时密钥变更。删除密钥会唤醒仍在等待令牌的请求，代理在换钥预算内重新选择，找不到可用密钥时返回 503。已发出的请求和已有流继续运行。下调并发上限时，旧流继续占用名额。在途数降到新上限以下前，新请求会等待或排队超时。扩容和解除上限会唤醒排队请求。

## 面板读数

点击模型名可查看近十分钟的[响应头与正文趋势](images/model-health.png)。空白时间段表示没有匹配样本，红点表示未收到响应头。模型暂避期间会显示剩余秒数。别名旁的秒数是该别名设置的切换等待窗口，最终生效值用离线预览核对。定时体检结果单独列出，详见[启用条件与额度](reference.md#定时体检)。

进入 `/dashboard`，按需在页面输入令牌。页面不提供写配置、管理密钥或触发推理的操作。成功率按已产生 HTTP 结果的转发请求计算。平均耗时截至代理交出响应，点击模型名可查看延迟和切换原因，完整传输耗时也可查看 Prometheus 的响应体时长。路由表显示已配置的主备关系及退役缓存剩余时间，目录可用性和推理能力需另行体检。

配置更新结果可查 `proxy_config_reloads_total`，标签为 `applied`、`unreadable`、`invalid`、`restart_required`。切换次数查 `proxy_model_failovers_total`。工具请求在切换前已发送给主模型，重要操作应由客户端自行保证幂等。

## Python 客户端

在已有 OpenAI Python SDK 的环境运行下例。客户端指向本机，服务端持有 NVIDIA 密钥。默认接入真实代理，若要测试本地模拟服务请将端口改为 `18888`。

```python
import os
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:8888/v1",
    api_key=os.getenv("NVIDIA_AUTH_BEARER_TOKEN") or "local",
    timeout=650.0,
    max_retries=0,
)
stream = client.chat.completions.create(
    model="my-chat",
    messages=[{"role": "user", "content": "请用一句话介绍你自己。"}],
    stream=True,
    max_tokens=128,
)
for event in stream:
    for choice in event.choices:
        print(choice.delta.content or "", end="", flush=True)
print()
```

此示例把重试交给代理，避免客户端重复发送。模型若只产生推理内容或工具请求，`delta.content` 可能为空。检查完整事件、模型能力和输出预算。SDK 的令牌是本机代理令牌，不要把上游密钥填进客户端。若应用默认使用 Responses API，请在应用里选择 Chat Completions。

## 随附脚本

使用 Python 3.11 或更新版本，在仓库根目录执行。演示与 413 检查依赖 `cargo build --locked --release` 生成的程序。它们使用临时目录和回环端口，不连接正在运行的真实代理。

| 命令 | 结果 | NVIDIA 请求 |
|---|---|---|
| `python3 scripts/demo.py` | 跑一次 413、主备切换、退役缓存、SSE 和面板检查后退出 | 无 |
| `python3 scripts/demo.py --serve --port 18888` | 验证后继续运行模拟服务，Ctrl+C 退出。端口占用时改用其他端口 | 无 |
| `python3 scripts/poke_413.py` | 只验证模拟配置下提示超限，要求推理 POST 次数为 0 | 无 |
| `python3 scripts/check_docs.py` | 检查本地文档链接、锚点、图片及配置示例 | 无 |
| `python3 scripts/probe_context_window.py z-ai/glm-5.3-flash 1000 2000` | 列出计划调用次数和合成字符数，默认不发请求 | 无 |
| `python3 scripts/probe_context_window.py --live z-ai/glm-5.3-flash 1000 2000` | 直接向 NVIDIA 发出至多两次合成请求，每次最多生成 1 个 token | 有，输入也消耗额度 |

上下文探测绕过本地代理、别名和限流。脚本读取 `NVIDIA_KEYS` 中的第一把非空密钥，未设置时读取 `NVIDIA_CONFIG_PATH` 或 `config.toml` 的第一把非空密钥，不加载 `.env`。数字是按每四个字符估算的输入量，实际输入量以返回的 `usage.prompt_tokens` 为准。超时、429、空结果或其他失败会中止探测并返回非零状态，单次失败无法证明上下文上限。
