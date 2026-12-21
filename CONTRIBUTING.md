# 参与贡献 / Contributing

欢迎提交最小复现、兼容性说明、文档改进和补丁。Please use synthetic prompts, simulated credentials and a local upstream. For sensitive reports see [SECURITY.md](SECURITY.md).

## 本地验证

安装稳定版 Rust、Clippy、rustfmt、Python 3.11+ 和 Node.js（仅用于检查面板脚本语法）。测试需要允许监听本机回环端口，不需要 NVIDIA 凭据。首次下载依赖需要网络。

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
FAILURE_LOG_DISABLE=1 cargo test --locked --all-targets
cargo build --release --locked
python3 scripts/demo.py
python3 scripts/poke_413.py
python3 scripts/check_docs.py
node --check src/dashboard/app.js
python3 scripts/probe_context_window.py demo/model 1000 2000
FAILURE_LOG_DISABLE=1 cargo test --release --locked --test compatibility check_keys_calls_only_catalog_and_redacts_keys
FAILURE_LOG_DISABLE=1 cargo test --release --locked --test operations --test pool_contract --test compatibility
```

- 路由、限流和 SSE 变更请用生产 `build_routes` 写回归测试。除了状态码，也要检查上游调用次数、令牌消耗和资源释放。
- 变更配置字段时同步默认值、热加载范围、[示例](config.toml.example)、[参考](docs/reference.md)和中英文快速开始。
- 面板资源在编译时嵌入程序，修改后重新构建。截图只用模拟数据，检查桌面与窄屏布局。
- PR 请注明用户可见行为、验证命令和兼容性影响。不要在 CI 中绑定真实 NVIDIA 密钥。

## 发布前检查

1. 从干净工作区执行上面的命令，确认 GitHub Actions 通过。确认 `Cargo.lock`、`src/dashboard/`、`src/proxy/`、`src/runtime.rs`、`src/catalog.rs`、测试、演示脚本和文档图片都在提交中。只提交已跟踪文件的修改会遗漏新模块。
2. 使用 `git status --short --untracked-files=all`、`git diff --cached --stat` 和 `git diff --cached --check` 检查发布范围。人工审阅暂存内容及历史，确认没有配置备份、日志、账号标识或凭据。忽略规则不保护已跟踪文件。
3. 若从旧版本升级，先用发布版 `--validate` 检查本地配置。未知 TOML 字段现在会报错。默认监听地址为 `127.0.0.1:8888`，非回环地址需要鉴权或显式放行。批量新增密钥返回值已脱敏，失败日志详情改为显式启用。
4. 在 GitHub 仓库设置中确认 Issues、Actions 和私密漏洞报告的启用状态。只在实际发布构建产物后提供下载链接。

## 二进制构建与发布

[发布工作流](.github/workflows/release.yml)支持 Linux x86_64 和 ARM64、macOS Intel 和 Apple Silicon、Windows x86_64。手动运行只上传 Actions 构建产物。推送与 `Cargo.toml` 版本一致的 `v` 标签时，工作流在 CI 和五个平台全部通过后创建 GitHub Release 草稿。人工检查文件和变更说明后再公开。构建产物目前未签名，也未做 macOS 公证。

本地先构建 release，再运行以下命令。脚本只打包本机目标，输出到 `target/dist/`，再解压检查版本、配置和密钥检查。解压后的程序还会连接本机模拟上游，验证 413、同模型换钥、SSE、监控面板和目录访问。校验和不能替代发布者签名。

```bash
python3 scripts/package_release.py --target "$(rustc --print host-tuple)"
```

可选的 GitHub 仓库简介

> Single-binary Rust proxy for NVIDIA APIs with key rotation, model failover, streaming chat, live config reloads and a built-in dashboard.

建议主题包括 `nvidia`、`openai-compatible`、`llm-proxy`、`rust` 和 `load-balancing`。
