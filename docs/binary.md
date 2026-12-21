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

打开 [Dashboard](http://127.0.0.1:8888/dashboard) 查看运行状态。在 OpenAI Chat Completions 客户端或 Magpie 中填入 `http://127.0.0.1:8888/v1`，从 [模型目录](http://127.0.0.1:8888/v1/models) 选择完整模型 ID。默认本机设置下客户端密钥可填 `local`。推理会消耗额度。升级时使用新版示例重新配置，旧别名与备用链已移除。

Use the base URL above and an upstream model ID. Use `local` as the client key only under the default loopback settings. Set `NVIDIA_KEYS` to comma-separated keys for independent credentials. Configure shared account limits in the sample file. Inference consumes quota. Press Ctrl+C to stop and close the terminal to clear its environment. [Project guide](https://github.com/JohnPengC/nvidia-key-proxy)
