# NVIDIA Key Proxy 与四个开源网关的设计对照

建议优先让新用户在没有 NVIDIA 凭据时验证主备切换，并控制失败日志里会留下什么。本轮已补齐流式结束状态和备用模型能力筛选，体检、路由预览和按模型监控见 [NVIDIA 兼容性指南](nvidia-roadmap.md)。继续保持[单进程、每把密钥由一个实例管理](design.md)的部署方式，同一把密钥分给多个副本时，各自的令牌桶无法保证合计速率。

以下基于 2026-12-20 查阅的官方文档和公开源码。优先级与验收条件是本项目建议，未做跨项目性能实测。

## P0 · 发布前让访客能复现一次故障转移

[Portkey Gateway 的快速开始](https://github.com/Portkey-AI/gateway#quickstart-2-mins)把启动命令、本机 API 和控制台地址、首次调用放在一起。其 [README 的功能表](https://github.com/Portkey-AI/gateway#readme)将带星号的追踪和可观测性等能力标为托管服务，不能据此推断本地控制台包含全部能力。

[快速开始](../README.md#快速开始)现提供无密钥演示和真实接入两条路径。可用以下命令单独验证[主备切换](../tests/operations.rs)，有凭据的用户再按[运维指南](README.zh-CN.md)检查目录、可选地发起真实推理，最后在 `/dashboard` 查看请求变化。

```bash
FAILURE_LOG_DISABLE=1 cargo test --locked --test operations failover_respects_target_and_skips_retired -- --exact
```

**验收** · 无真实凭据时应看到 1 个测试通过。测试内两次聊天都收到 `X-Proxy-Model: backup` 和 `X-Proxy-Failover: 1`，模拟上游共收到三次调用。第一次主模型返回 410，第二次直接跳过已退役的主模型。这个用例不访问 NVIDIA，首次构建可能需要下载 Rust 依赖。

## P0 · 限制失败日志的内容和留存

[CLIProxyAPI 的公开配置](https://github.com/router-for-me/CLIProxyAPI/blob/main/config.example.yaml#L1416-L1433)将请求记录与错误归档分开。示例默认关闭请求记录，关闭时错误文件仍默认最多保留 10 个，另有总容量开关。该项目使用 [MIT 许可](https://github.com/router-for-me/CLIProxyAPI/blob/main/LICENSE)。

本项目的[失败日志写入器](../src/failure_log.rs)默认省略错误原文、详情和请求摘要，只有显式设置 `FAILURE_LOG_INCLUDE_DETAILS=1` 才记录。设置 `FAILURE_LOG_MAX_BYTES` 开启轮转，可用 `FAILURE_LOG_MAX_ARCHIVES` 限制[归档份数](reference.md#日志与可观测性)。

**验收** · 模拟上游把唯一测试字符串回显到错误正文，默认日志和面板均不得出现该字符串。按示例连续触发轮转，执行清理后归档数量不超过配置值，当前文件仍可写。

## P1 · 区分 HTTP 成功、流传输结束和模型回答结束

[CLIProxyAPI 的流式配置](https://github.com/router-for-me/CLIProxyAPI/blob/main/config.example.yaml#L305-L308)把重试限制在发出首字节之前，默认关闭。本项目已在[交付响应后禁止重放](design.md#截止时间重试与响应提交)，应保留这条约束。

[面板](../src/dashboard/index.html)按 2xx 计算 HTTP 成功率。[响应体计时器](../src/proxy/lifecycle.rs)在正常 EOF 时记为 `complete`。[流解析器](../src/proxy.rs)单独识别错误与结束标记，通过 `proxy_sse_outcomes_total` 报告流式结果。

**验收** · 扩展[现有 SSE 不重放测试](../tests/operations.rs)，分别模拟正常终止、流内错误后正常关闭、缺少结束标记。单独标记三种结果，缺少标记时显示“结束未确认”。每例只调用一次上游，原始字节保持不变。保留现有超时、取消和读错统计。

## P1 · 切换前检查备用模型能否处理请求

[LiteLLM 的路由文档](https://docs.litellm.ai/docs/proxy/reliability)区分普通故障和上下文超限，后者可优先使用专门的有序备用列表。`context_window_fallbacks` 位于[公开 Router](https://github.com/BerriAI/litellm/blob/main/litellm/router.py)，[许可证](https://github.com/BerriAI/litellm/blob/main/LICENSE)另列企业目录。

本项目的[调度器](../src/proxy/dispatch.rs)会跳过超出提示上限的目标。现在也能按目标[声明能力](reference.md#按请求筛选备用模型)，跳过明确不兼容的目标，未声明时保留现状。继续执行原有 413 限制及共享重试预算。

**验收** · 主模型返回 503，第一备用模型明确不支持工具，第二备用支持。在仅剩一次尝试时直接调用第二备用，验证工具定义未被删改。若无兼容备用则保留主模型错误。普通 400、429 仍不切换。

## P2 · 让管理员按标识移除密钥

Bifrost 的[公开 HTTP 路由](https://github.com/maximhq/bifrost/blob/main/transports/bifrost-http/handlers/providers.go#L260-L271)支持通过 `key_id` 查询、修改、删除上游密钥。这里只借鉴 [Apache-2.0 仓库](https://github.com/maximhq/bifrost/blob/main/LICENSE)中的路由设计，管理权限细分见[企业版 RBAC 说明](https://docs.getbifrost.ai/enterprise/rbac)。

目前[列表返回掩码](../src/key_pool.rs)，[删除需在请求体提供原值](../src/lib.rs)。有多人轮换需求时，可在管理列表增加不含密钥片段的随机 ID。保留现有删除方式，沿用[运行时增删与配置热加载规则](README.zh-CN.md#热加载范围)。

**验收** · 两把掩码相同的密钥可分别移除，旧 ID 不会误删新密钥。仅修改别名时保留 ID，重启后要求重新获取列表。面板和指标不展示这些 ID。
