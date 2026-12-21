# NVIDIA Key Proxy · 二进制快速开始 / Binary quick start

从同一版本取得对应平台的压缩包和同名 `.sha256` 文件。解压前在下载目录运行 `shasum -a 256 -c <文件名>.sha256`。Windows 可使用 `Get-FileHash <文件名> -Algorithm SHA256` 对照摘要。校验和用于检查文件完整性。

Download the archive and checksum for your operating system and CPU. Verify the SHA256 digest before extraction. Run the following commands inside the extracted directory. Keep your key out of the config, shell history and screenshots.

## macOS / Linux · Bash

```bash
cp -n config.toml.example config.toml
read -rsp 'NVIDIA API key: ' NVIDIA_KEYS
echo
export NVIDIA_KEYS
./nvidia-key-proxy --validate && ./nvidia-key-proxy
```

## Windows · PowerShell

```powershell
if (!(Test-Path config.toml)) { Copy-Item config.toml.example config.toml }
$secret = Read-Host 'NVIDIA API key' -AsSecureString
$env:NVIDIA_KEYS = [System.Net.NetworkCredential]::new('', $secret).Password
.\nvidia-key-proxy.exe --validate
if ($LASTEXITCODE -eq 0) { .\nvidia-key-proxy.exe }
```

默认只监听本机。打开 [Dashboard](http://127.0.0.1:8888/dashboard) 查看状态。将 OpenAI Chat Completions 客户端的 Base URL 设为 `http://127.0.0.1:8888/v1`，模型填 `my-chat`、`my-reasoning` 或 `qwen-fast`，默认本机鉴权关闭时客户端密钥可填 `local`。模型可用性取决于 NVIDIA 账号。更换模型请编辑 `config.toml` 的 `[model_aliases]`。推理可能消耗额度。

The sample listens on loopback only. Use Chat Completions with base URL `http://127.0.0.1:8888/v1`, model `my-chat` or `my-reasoning` (GLM) or `qwen-fast` (Qwen) and client key `local` under the default local settings. Inference consumes quota. Stop with Ctrl+C and close the terminal to clear its environment. See the [project guide](https://github.com/JohnPengC/nvidia-key-proxy) for authentication and failover.
