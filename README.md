# NVIDIA Key Proxy

[English](README.en.md) · [配置与接口](docs/reference.md) · [排障](docs/README.zh-CN.md) · [架构](docs/design.md) · [贡献](CONTRIBUTING.md)

**给多个 NVIDIA API Key 提供一个本地 Chat Completions 地址。** 客户端指定模型，代理负责选密钥、分配并发和管理冷却。一次请求的所有尝试使用同一个模型 ID。

Rust 单进程，内置监控面板，无需数据库、前端构建工具或本地 GPU。推理在 NVIDIA 托管服务上执行。本项目由社区维护，与 NVIDIA 官方无隶属关系。

> 本分支对应 v0.2.0。v0.1.0 的别名、模型切换和体检配置已移除。升级前请先阅读[迁移指南](docs/migration.md)。使用旧版二进制请看 [v0.1.0 文档](https://github.com/JohnPengC/nvidia-key-proxy/tree/v0.1.0)。

## 什么时候适合用

| 情况 | 代理的行为 |
|---|---|
| 多个客户端同时请求 | 从可用密钥中按令牌余量和当前负载选择 |
| 上游返回 429 | 冷却受限密钥及配置的共享组。有其他独立可用额度时，在预算内换钥重试 |
| 所有候选都受限 | 保留上游限流响应及等待提示。后续请求无可用密钥时返回 503 |
| 401 且未指定等待时间 | 有其他可用密钥时换钥。与 429 共用重试预算 |
| 上游 5xx、超时或网络中断 | 默认不重试，详见[重试策略](docs/reference.md#重试和冷却) |
| 模型退役或容量不足 | 返回错误，由客户端决定是否更换模型 |
| 流式请求只有心跳 | 等待有效内容，超过时限返回 504。已提交的流不会重放 |

只使用有权调用的账户和额度。代理无法自动判断多把密钥是否共用配额，同一账户或组织的共享额度请[显式分组](docs/reference.md#共享限速)。

## 快速开始

使用稳定版 Rust 从源码构建。已有对应版本压缩包可直接查看[二进制指南](docs/binary.md)。

```bash
cargo build --release --locked
```

### 先试用，不需要真实密钥

安装 Python 3.11+ 后运行以下命令。模拟上游只在本机监听，演示请求体过大时本地拒绝、429 后换钥、SSE 和面板。看到 `429 -> second key -> 200` 后打开[演示面板](http://127.0.0.1:18888/dashboard)，按 Ctrl+C 停止。

```bash
python3 scripts/demo.py --serve --port 18888
```

### 接入 NVIDIA

在新目录或首次使用时，复制 [config.toml.example](config.toml.example) 为 `config.toml`。只需将文件开头的 `keys` 替换为自己的密钥数组。不要把真实凭据提交到 Git。

```toml
keys = ["第一把密钥", "第二把密钥"]
```

也可通过环境变量 `NVIDIA_KEYS` 提供英文逗号分隔的密钥，优先于文件。不要在命令历史中粘贴密钥。以下命令在项目根目录执行。

```bash
./target/release/nvidia-key-proxy --check-config
./target/release/nvidia-key-proxy --check-keys
./target/release/nvidia-key-proxy
```

第一步仅离线校验。第二步可选，依次检查模型目录的 HTTP 状态，不发推理请求。目录可读不保证模型权限或剩余额度。

### 发一条消息

新开终端，确认 `/health` 返回 204。从目录中选择账户可访问的完整模型 ID，替换示例中的模型名。最后一条命令消耗上游额度。

```bash
curl -i http://127.0.0.1:8888/health
curl http://127.0.0.1:8888/v1/models
curl -N http://127.0.0.1:8888/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"nvidia/nemotron-3.5-super-vl-120b-a12b","messages":[{"role":"user","content":"你好"}],"stream":true,"max_tokens":512}'
```

示例选用本次实测能返回正文的模型。目录包含非聊天模型，列出 ID 不保证推理成功。见 [33 个模型的直连与代理实测](docs/model-check.md)。

### Magpie 和 Claude Code

1. 在 Magpie 添加 OpenAI Chat Completions 提供商，Base URL 填 `http://127.0.0.1:8888/v1`。若客户端自动补全 `/v1`，只填主机和端口。
2. 默认仅本机监听且未开启鉴权。客户端强制要求密钥时可填 `local`。开启鉴权后请填代理的客户端令牌。
3. 选取完整 NVIDIA 模型 ID。让 Claude Code 继续连接 Magpie，由 Magpie 负责 Anthropic Messages 转换。直接向此代理发送 `/v1/messages` 或 `/v1/responses` 会得到 501。
4. 若需要模型切换，在 Magpie 配置。建议排障时先关闭外层自动重试，避免多个独立请求叠加等待。

## 监控与排障

打开[本机面板](http://127.0.0.1:8888/dashboard)，先看请求卡在选择密钥、等待响应头还是等待首段内容，再看单钥限频次数和冷却倒计时。面板还显示上游报告的 Token 用量、429 次数、各阶段超时、网络错误和配置重载结果。点击模型名查看响应头、首段正文、工具调用和整段流的延迟分布。

![本机模拟请求的密钥池和并发监控](docs/images/dashboard.png)

[手机布局](docs/images/mobile.png) · [延迟详情](docs/images/model-health.png) · [超时与日志排障](docs/README.zh-CN.md) · [安全说明](SECURITY.md)

默认监听回环地址。对外部署前配置代理鉴权、TLS 及访问控制。进程内的限流、临时密钥和统计不会在重启或多个实例间同步。

[MIT License](LICENSE)
