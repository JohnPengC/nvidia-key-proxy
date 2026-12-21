# 开源网关设计取舍

v0.2.0 将服务边界缩小到单机 NVIDIA 多密钥管理。下面保留早期评估采用的外部参考，方便后续复查。它们不代表性能排名。

| 设计议题 | 本项目的决定 |
|---|---|
| 上手成本 | 无密钥的本地演示，同一条请求可重现限流和换钥 |
| 提供商与模型选择 | 由上层客户端负责，代理不维护模型能力表 |
| 配额约束 | 单钥、共享组和进程总额度一同检查。跨机协调留给部署方 |
| 可观测性 | 默认脱敏，内置监控面板，不持久化对话 |
| 故障排查 | 分开统计响应头、正文和流结束。保留上游错误与等待提示 |

## 原评估参考

- [Portkey Gateway 的快速开始](https://github.com/Portkey-AI/gateway#quickstart-2-mins)
- [README 的功能表](https://github.com/Portkey-AI/gateway#readme)
- [CLIProxyAPI 的公开配置](https://github.com/router-for-me/CLIProxyAPI/blob/main/config.example.yaml#L1416-L1433)
- [MIT 许可](https://github.com/router-for-me/CLIProxyAPI/blob/main/LICENSE)
- [CLIProxyAPI 的流式配置](https://github.com/router-for-me/CLIProxyAPI/blob/main/config.example.yaml#L305-L308)
- [LiteLLM 的路由文档](https://docs.litellm.ai/docs/proxy/reliability)
- [公开 Router](https://github.com/BerriAI/litellm/blob/main/litellm/router.py)
- [许可证](https://github.com/BerriAI/litellm/blob/main/LICENSE)
- [公开 HTTP 路由](https://github.com/maximhq/bifrost/blob/main/transports/bifrost-http/handlers/providers.go#L260-L271)
- [Apache-2.0 仓库](https://github.com/maximhq/bifrost/blob/main/LICENSE)
- [企业版 RBAC 说明](https://docs.getbifrost.ai/enterprise/rbac)
