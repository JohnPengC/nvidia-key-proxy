# NVIDIA 流式聊天实测

2026-12-21 UTC，从同一台机器、同一把授权密钥访问 [NVIDIA 模型目录](https://integrate.api.nvidia.com/v1/models)，得到 33 个不同 ID。每个 ID 都用直连和本地 v0.2.0 代理各测一次。结果仅代表当时的账户、网络与服务状态。

## 选模型

- 首先试 `nvidia/nemotron-3.5-super-vl-120b-a12b` 和 `nvidia/nemotron-3-nano-omni-30b-a3b-reasoning`。首轮两条路径均在 1.5 秒内返回正文并结束。
- `poolside/laguna-xs-2.1` 也能回答，首轮直连总耗时 11.50 秒。
- `nvidia/nemotron-3.5-lightning-30b-a3b` 和 `thinkingmachines/inkling-2-mini` 在短预算下可能只有推理片段。将 `max_tokens` 改成 512 后，两者经代理分别在 2.94、1.97 秒内返回正文并结束。
- 上述五个模型都通过了 512 Token 的代理短文本复测。未测长上下文、图像、工具调用或 Claude Code 端到端任务。目录含嵌入和其他专用模型，本表只评估聊天接口。

另有 `qwen/qwen4-35b-a3b` 在隔离测试中放宽时限后能回答，但等待超过一分钟。建议交互使用保留默认 30 秒，避免所有慢请求长期占用连接。

## 如何读表

使用 `POST /v1/chat/completions`，单条用户消息为 `Reply only OK`，`stream=true`，首轮 `max_tokens=64`。直连总时限 35 秒，代理使用默认响应头时限 30 秒、默认用量注入和单密钥配置。两路分批请求，没有用本机正在服务的密钥池。耗时为客户端从发起到结束或失败的总时间，包含建连与传输，不能据此估算代理开销。正文表示同时观察到非空正文与 `[DONE]`，未评价答案质量。

| 模型 | 直连 | 经代理 |
|---|---|---|
| `nvidia/nemotron-3.5-super-vl-120b-a12b` | 正文 · 1.33 s | 正文 · 0.94 s |
| `nvidia/nemotron-3-nano-omni-30b-a3b-reasoning` | 正文 · 1.47 s | 正文 · 0.88 s |
| `thinkingmachines/inkling-2-mini` | 正文 · 3.08 s | 仅推理 · 2.94 s |
| `poolside/laguna-xs-2.1` | 正文 · 11.50 s | 正文 · 4.58 s |
| `nvidia/nemotron-3.5-lightning-30b-a3b` | 仅推理 · 2.55 s | 仅推理 · 1.40 s |
| `minimaxai/minimax-m3.1-flash` | 未收到响应头 · 35.00 s | HTTP 504 · 30.00 s |
| `qwen/qwen4-35b-a3b` | 未收到响应头 · 35.00 s | HTTP 504 · 30.00 s |
| `z-ai/glm-5.3-flash` | 未收到响应头 · 35.00 s | HTTP 504 · 30.00 s |
| `fastino/gliner2-pii` | 未收到响应头 · 35.00 s | HTTP 504 · 30.00 s |
| `moonshotai/kimi-k3.1-pro` | 未收到响应头 · 35.00 s | HTTP 504 · 30.00 s |
| `nvidia/nemotron-3.5-bolt-e4b` | 未收到响应头 · 35.00 s | HTTP 504 · 30.00 s |
| `nvidia/riva-translate-4b-instruct-v2` | 未收到响应头 · 35.00 s | HTTP 504 · 30.00 s |
| `stepfun-ai/step-5-preview` | 未收到响应头 · 35.00 s | HTTP 504 · 30.00 s |
| `thinkingmachines/inkling-2-small` | HTTP 529 · 1.25 s | HTTP 529 · 0.46 s |
| `nvidia/nemotron-3-ultra-550b-a55b` | HTTP 400 · 0.84 s | HTTP 400 · 0.39 s |
| `nvidia/ai-synthetic-video-detector` | HTTP 400 · 0.91 s | HTTP 400 · 0.24 s |
| `nvidia/ising-calibration-1.5-31b` | HTTP 400 · 1.27 s | HTTP 400 · 0.23 s |
| `nvidia/llama-3.2-nemoretriever-1b-vlm-embed-v1` | HTTP 404 · 0.80 s | HTTP 404 · 0.23 s |
| `perplexity-ai/pplx-decider-v1.3` | HTTP 404 · 0.80 s | HTTP 404 · 0.65 s |
| `nvidia/embed-qa-4` | HTTP 404 · 0.83 s | HTTP 404 · 0.23 s |
| `nvidia/nemotron-3.5-decision-8b` | HTTP 404 · 0.88 s | HTTP 404 · 0.23 s |
| `snowflake/arctic-embed-l` | HTTP 404 · 0.90 s | HTTP 404 · 0.23 s |
| `google/gemma-3-4b-it` | HTTP 404 · 0.94 s | HTTP 404 · 0.42 s |
| `nvidia/nvclip` | HTTP 404 · 0.95 s | HTTP 404 · 0.23 s |
| `nvidia/nemotron-3.5-embed-8b` | HTTP 404 · 0.96 s | HTTP 404 · 0.23 s |
| `nvidia/llama-3.1-nemotron-safety-guard-8b-v3` | HTTP 404 · 0.97 s | HTTP 404 · 0.24 s |
| `nvidia/llama-3.2-nv-embedqa-1b-v1` | HTTP 404 · 1.00 s | HTTP 404 · 0.23 s |
| `nvidia/nemotron-3.5-embed-1b` | HTTP 404 · 1.00 s | HTTP 404 · 0.23 s |
| `google/gemma-3-12b-it` | HTTP 404 · 1.01 s | HTTP 404 · 0.35 s |
| `nvidia/nv-embedqa-mistral-7b-v2` | HTTP 404 · 1.04 s | HTTP 404 · 0.24 s |
| `bigcode/starcoder2-15b` | HTTP 404 · 1.04 s | HTTP 404 · 0.24 s |
| `nvidia/llama-3.1-nemoguard-8b-topic-control` | HTTP 404 · 1.09 s | HTTP 404 · 0.23 s |
| `nvidia/cosmos-reason2-8b` | HTTP 404 · 1.23 s | HTTP 404 · 0.31 s |

## 结果解释

- 直连 35 秒无响应头的 8 个 ID 经代理全部返回 504，面板记录 8 次响应头超时。未观察到 429。换钥重试没有限频信号可依据。
- 3 个 HTTP 400 的直连复测均返回 `DEGRADED function cannot be invoked`。16 个 HTTP 404 的两路状态一致，其中 Gemma 3 12B 复测提示当前账户找不到对应函数。不能据此推断模型已全面下线。Inkling 2 Small 两路均为 HTTP 529。
- [MiniMax M3.1 Flash](https://build.nvidia.com/minimaxai/minimax-m3.1-flash/modelcard) 支持文本输入。直连未加用量参数时，一次 35 秒未收到响应头，另一次约 112.67 秒以 curl 错误 16 结束，未取得 HTTP 状态。加入默认用量参数后，直连约 0.75 秒完成 TLS，125 秒仍无响应头。强制 HTTP/1.1 也在 45 秒内未收到响应头。经代理分别使用 64 和 512 Token，均在约 30 秒返回 504。
- Qwen4 35B 追加直连时约 0.75 秒完成 TLS，74.11 秒才收到首字节，75 秒截止时未见正文。隔离代理将响应头时限调至 100 秒后，512 Token 测试约 85.56 秒收到代理首字节，86.17 秒返回完整正文并结束。单次成功不保证下次耗时。
- GLM 5.3 Flash、Kimi K3.1 Pro 和 Bolt E4B 追加直连均等了 75 秒仍无响应头。
- [代理响应头计时](../src/proxy/upstream.rs)覆盖发送到获得上游响应头的过程，可能包含连接、网络传输和上游排队。未收到响应头时，延长首段内容超时没有作用。具体排查见[使用指南](README.zh-CN.md)。
