# NVIDIA Key Proxy

[English](README.en.md) · [配置与接口](docs/reference.md) · [运维排障](docs/README.zh-CN.md) · [设计说明](docs/design.md) · [贡献指南](CONTRIBUTING.md)

**为 NVIDIA 托管模型提供一个稳定的本地 Chat Completions 地址。** 客户端只填一个模型别名。代理在多把 NVIDIA 密钥之间分配请求，遇到限流时冷却对应密钥，遇到模型退役或容量故障时可切到配置好的备用模型。

适合在一台机器上给编辑器、脚本或小团队共用。Rust 单进程，自带监控页面，无需数据库或前端构建工具。它调用远程推理服务，运行代理的机器无需 NVIDIA GPU。项目由社区维护，与 NVIDIA 官方无隶属关系。

| 遇到的问题 | 代理如何处理 |
|---|---|
| 某把密钥收到 429 | 冷却该密钥，后续请求从可用池选择。当前请求不因 429 改投另一模型 |
| 模型下架，但不想逐个改客户端 | 配置别名和有序备用列表，查看响应头确认实际模型 |
| 返回 200 却没有回答 | 识别特定非流式空壳响应，按预算缩小输出上限重试 |
| 生成时间长、客户端中途断开 | 流结束或取消时释放并发许可，已交付的流不会重放 |

> 主要支持 `/v1/chat/completions`，包括 SSE。工具调用和多模态取决于目标模型。暂不支持 Responses API、Anthropic Messages、租户计费或跨实例共享限流。请遵守上游的使用与配额规则。

## 快速开始

如果已经取得对应平台的压缩包，请按[二进制快速开始](docs/binary.md)校验并启动。下面介绍从源码构建。

安装 [Rust 稳定版和 Cargo](https://rustup.rs/)。下面的命令使用 Bash 或 Zsh，在项目根目录执行。首次构建需要下载依赖。

```bash
git clone https://github.com/JohnPengC/nvidia-key-proxy.git
cd nvidia-key-proxy
cargo build --release --locked
./target/release/nvidia-key-proxy --help
```

### 路径 A · 先用模拟模型体验

仅需额外安装 Python 3.11+，只用标准库。脚本启动刚构建的代理和临时模拟上游，不读取项目中的密钥，不调用 NVIDIA。

```bash
python3 scripts/demo.py --serve --port 18888
```

看到 `PASS  my-chat -> demo/primary (410) -> demo/backup (200)` 后，打开 [演示面板](http://127.0.0.1:18888/dashboard)。在另一个终端试一条请求。

```bash
curl -i http://127.0.0.1:18888/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"my-chat","messages":[{"role":"user","content":"Hello"}]}'
```

预期响应正文包含 `Hello from the local backup.`，响应头 `X-Proxy-Model` 为 `demo/backup`。按 Ctrl+C 结束演示。只想跑自检可执行 `python3 scripts/demo.py`，脚本会自动退出。

### 路径 B · 接入真实 NVIDIA 模型

1. 在 [NVIDIA API Catalog](https://build.nvidia.com/explore/discover) 获取密钥，选择支持聊天的模型。复制示例配置并在终端粘贴密钥，输入不会回显。多把密钥用英文逗号分隔。

   ```bash
   cp -n config.toml.example config.toml
   printf 'NVIDIA key(s): '
   read -rs NVIDIA_KEYS
   echo
   export NVIDIA_KEYS
   ```

2. 打开 `config.toml`，核对以下设置。示例已包含它们，不要重复追加同名表。将示例模型替换成当前账号可用的实际 ID。

   ```toml
   listen_addr = "127.0.0.1:8888"
   base_url = "https://integrate.api.nvidia.com"
   request_timeout_seconds = 600

   [model_aliases]
   "my-chat" = "z-ai/glm-5.3-flash"
   "my-reasoning" = "z-ai/glm-5.3-flash"
   "qwen-fast" = "qwen/qwen4-35b-a3b"
   ```

3. 检查配置并启动。若目录检查显示 `missing`，请先更换目标。目录中存在模型不代表当前账号能成功推理。

   ```bash
   ./target/release/nvidia-key-proxy --validate
   ./target/release/nvidia-key-proxy --check-config
   ./target/release/nvidia-key-proxy
   ```

4. 新开终端。就绪检查返回 204 后再发送对话。第二条命令会消耗上游额度，`-N` 让 curl 实时显示流式输出。

   ```bash
   curl -i http://127.0.0.1:8888/health
   curl -N http://127.0.0.1:8888/v1/chat/completions \
     -H 'Content-Type: application/json' \
     -d '{"model":"my-chat","stream":true,"max_tokens":128,"messages":[{"role":"user","content":"请用一句话介绍你自己。"}]}'
   ```

### 连接已有客户端

| 设置 | 填写值 |
|---|---|
| 接口类型 | OpenAI Chat Completions |
| SDK Base URL | `http://127.0.0.1:8888/v1`，若客户端自动补 `/v1` 则只填主机和端口 |
| Model | 日常任务选 `my-chat`，复杂推理选 `my-reasoning`，直连 Qwen 选 `qwen-fast`。列表没有别名时手工填写 |
| API Key | 默认本机模式可填 `local`，启用鉴权后填代理的 `auth.bearer_token`。NVIDIA 密钥只交给代理 |

服务端 `base_url` 不带 `/v1`。完整示例和 Python 接入方法见[使用指南](docs/README.zh-CN.md)。

## 启用备用模型

示例中的 `my-chat` 和 `my-reasoning` 都指向 GLM。启用下方配置后，日常任务等 30 秒，复杂推理等 180 秒。等待窗口只限制主模型返回响应头的时间，不改变推理档位。短问答或补全可以用 `qwen-fast` 直连 Qwen。

自动切换默认关闭。先确认主备模型都能处理应用需要的上下文、工具和图片。在文件末尾添加以下两个表，或取消示例中相应的注释。备用链使用真实模型 ID，等待窗口使用已配置的别名。

```toml
[model_fallbacks]
"z-ai/glm-5.3-flash" = ["qwen/qwen4-35b-a3b"]

[alias_fallback_timeout_seconds]
"my-chat" = 30
"my-reasoning" = 180
```

如果某个备用模型只适合文本，可以在 [`model_capabilities`](docs/reference.md#模型故障转移与热加载) 中为它设置 `tools = false` 和 `images = false`。携带对应输入的请求会跳过该目标，不消耗重试次数。未声明的能力仍会尝试。

别名、主备列表、能力声明、密钥清单、并发和超时等设置支持热加载，通常 1～2 秒生效。无效变更保留旧版本。监听地址、鉴权和上游地址变更需要重启。满足切换条件、有兼容目标且还有重试预算时，代理可以切换模型，切换可能产生额外用量。详见[触发条件与超时](docs/reference.md#模型故障转移与热加载)。

### 主力模型经常要等很久怎么办

- 偶尔赶时间，客户端直接填 `qwen-fast`。
- 用 `--explain-route my-chat --json` 和 `--explain-route my-reasoning --json` 核对 `targets[0].header_timeout_seconds`。没有合适的备用目标或重试预算时，代理会停用提前切换。
- 如果主模型反复变慢，可以启用[慢模型暂避与自动恢复](docs/reference.md#慢模型暂避与自动恢复)。没有兼容备用时仍使用原模型。
- 在面板点击模型名查看响应头和正文的延迟趋势。[定时体检](docs/reference.md#定时体检)会发送真实推理，默认关闭。

## 检查路由和模型能力

想知道携带工具的流式请求会选哪个备用模型，可以先用离线预览。只需要配置文件，不需要密钥。把提示长度换成自己的估算值。

```bash
./target/release/nvidia-key-proxy --explain-route my-chat --requires tools,streaming --prompt-tokens 12000
```

要确认当前账号能否使用模型，可以主动发起体检。下面的命令只测一个目标，最多消耗两次推理额度。结果会显示中文流式结束标记和工具调用参数是否符合预期，报告不含对话正文。

```bash
./target/release/nvidia-key-proxy --check-config --probe --model my-chat --checks stream,tools --max-probe-requests 2 --json
```

自动化验收请检查退出码。体检未全部发出时，`complete` 和 `ok` 均为 `false`，命令返回 1。目录返回 429 或携带 `Retry-After` 时，本轮跳过推理检查。

排查慢响应时可[分别测量响应头、首段推理和正文](docs/nvidia-roadmap.md#诊断首段正文延迟)。更多示例见 [JSON Schema、长上下文及结果解读](docs/nvidia-roadmap.md)。若多把密钥共用额度，可以按需启用[总限速和分组限速](docs/reference.md#共享限速)。

## 监控与诊断

打开 [本机面板](http://127.0.0.1:8888/dashboard) 查看最近 10 分钟的请求趋势、可用密钥、切换次数和热加载版本。HTTP 成功率按 2xx 计算。排查回答截断时，单独查看「流式回答」里的上游错误、结束未确认和传输中断。点击主备模型名查看[延迟分位数与切换原因](docs/images/model-health.png)。下图为模拟流量，数据不代表 NVIDIA 性能。[查看手机布局](docs/images/mobile.png)

![监控面板展示请求趋势、密钥池与主备模型路由](docs/images/dashboard.png)

| 检查 | 作用 | 访问上游 |
|---|---|---|
| `--validate` | 解析配置并执行本地校验 | 否 |
| `--check-config` | 对照目录检查别名、主模型与备用模型 | 只查目录 |
| `--check-config --probe` | 第一把密钥对每个不同目标做一次短对话，单次最多生成 128 个 token | 真实推理 |
| `GET /live`、`GET /health` | 查看进程存活与密钥池就绪状态 | 否 |
| `GET /metrics` | 读取 Prometheus 指标 | 否 |

默认仅监听本机。对外提供服务前请启用鉴权、配置 HTTPS 反向代理并限制管理接口访问。请勿提交密钥、`.env`、`config.toml`、请求正文和日志。参见[安全说明](SECURITY.md)。

## 进一步了解

- [配置字段、管理接口与指标](docs/reference.md) · [配置示例](config.toml.example)
- [脚本与常见故障](docs/README.zh-CN.md) · [架构与设计评估](docs/review.md) · [同类项目对照](docs/comparison.md) · [NVIDIA 兼容性与路由验证](docs/nvidia-roadmap.md)
- [报告问题](https://github.com/JohnPengC/nvidia-key-proxy/issues) · [参与贡献](CONTRIBUTING.md) · [MIT License](LICENSE)
