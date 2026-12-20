# 安全说明 / Security

**请勿在公开 Issue 或 PR 发布凭据、配置全文、请求正文、日志或未修复问题的利用细节。** 请通过 [GitHub 私密漏洞报告](https://github.com/JohnPengC/nvidia-key-proxy/security/advisories/new)联系维护者。请说明影响范围、版本及使用模拟凭据的最小复现步骤。

Use [private vulnerability reporting](https://github.com/JohnPengC/nvidia-key-proxy/security/advisories/new) for sensitive issues. Include the version, impact and a minimal reproduction with dummy credentials. Do not publish credentials, logs or unpatched vulnerability details in an issue.

## 部署前

- 默认绑定本机回环地址。对外服务前开启 `auth.enabled`，使用独立的客户端令牌和管理令牌，配置 TLS 和访问控制。管理令牌留空会关闭 `/admin/keys`。配置了管理令牌后，面板数据也使用该令牌。
- 仅配置可信的 HTTPS 上游。代理会向上游发送实际密钥和请求内容。备用模型也会收到相同消息与工具定义。限制配置文件写权限，避免其他本机用户通过热加载更改路由。
- `.env` 和 `config.toml` 只用于本机。不要把真实密钥放进示例、URL、截图、终端录屏或 Issue。开启 `FAILURE_LOG_INCLUDE_DETAILS=1` 会额外记录上游错误节选与请求摘要，可能含敏感信息。限制文件访问和保留期限，必要时设置 `FAILURE_LOG_DISABLE=1`。参见 [OWASP 日志建议](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html#data-to-exclude)。
- 若凭据已泄露，先撤销或轮换受影响密钥，再按 [GitHub 敏感信息清理指南](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/removing-sensitive-data-from-a-repository)处理历史记录和其他副本。
