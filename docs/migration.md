# 从 v0.1.0 升级到 v0.2.0

v0.2.0 移除了模型路由。客户端必须发送 NVIDIA 的完整模型 ID。旧版配置即使只留下空的模型配置表，也会触发未知字段错误。

独立的 Prometheus `/metrics` 接口已删除。请移除 `[observability]` 下的 `enable_metrics` 和 `metrics_path`，停止旧的抓取任务，改用 `/dashboard` 查看统计。

## 并行试用

保留旧文件和旧程序。请在单独目录解压新版，或从源码构建后使用一个独立配置文件。下面的 Bash 示例使用未占用的本机端口。先确认 `config.local.toml` 没有被其他服务使用。

```bash
cp -n config.toml.example config.local.toml
chmod 600 config.local.toml
export NVIDIA_CONFIG_PATH="$PWD/config.local.toml"
export NVIDIA_LISTEN_ADDR=127.0.0.1:18889
```

1. 用编辑器向新文件迁移 `keys`、鉴权、共享分组和限流设置。若使用 `NVIDIA_KEYS`，它会覆盖文件中的密钥。不要把真实凭据写入命令行。
2. 执行 `./target/release/nvidia-key-proxy --check-config`。校验通过后执行 `./target/release/nvidia-key-proxy`，访问 [18889 测试面板](http://127.0.0.1:18889/dashboard)。
3. 在客户端创建独立的测试提供商，使用 `http://127.0.0.1:18889/v1` 和完整模型 ID。确认普通与流式请求正常、密钥池数量正确后再切换生产地址。两个进程不会共享配额计数，测试期间避免同时压测。
4. 若需回滚，停止新版，将客户端指回原来的服务，保留旧配置配合旧二进制使用。关闭测试终端以清除本次环境变量。

## 配置对照

| v0.1.0 | v0.2.0 |
|---|---|
| `model_aliases`、`model_fallbacks`、`model_capabilities`、`slow_model` | 删除。模型选择、能力匹配和切换移至 Magpie 或其他客户端 |
| `model_fallback_timeout_seconds`、`model_header_timeout_seconds`、`alias_fallback_timeout_seconds` | 统一用 `timeout.response_headers_seconds` |
| `request_timeout_seconds`、`request_timeout_streaming_seconds` | 用 `timeout.request_seconds` 控制总时长，另设首段和空闲时限 |
| `upstream_connect_timeout_secs` | 改为 `timeout.connect_seconds` |
| `concurrency_limit_per_model`、`concurrency_queue_timeout_ms` | 改为顶层 `max_concurrency` 和 `max_concurrency_per_key`。满载时快速返回 503 |
| `scheduled_probe`、`--probe`、`--explain-route` | 删除。用 `--check-config` 离线校验，用 `--check-keys` 检查目录访问 |
| `request_max_prompt_tokens*`、`est_*`、`max_tokens_max` | 删除。只限制请求字节数，模型上下文限制由上游判断 |
| `synthesize_empty_choices`、`retry_on_empty_shell`、`empty_shell_*` | 删除。典型空响应返回 502，保留客户端输出预算 |
| `retry_on_500`、`retry_on_503`、`probe_before_503_retry`、`circuit_breaker_*` | 删除。改用统一的[错误策略](reference.md#重试和冷却) |

监控消费者请移除主备模型、模型队列和预估 Token 拒绝指标。面板 API 新增 `pool`、`ongoing`、`errors`，趋势第四列改为重试总数。响应不再生成 `X-Proxy-Model` 或 `X-Proxy-Failover`。
