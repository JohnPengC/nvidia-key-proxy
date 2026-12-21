# NVIDIA Key Proxy

[简体中文](README.md) · [Example configuration](config.toml.example) · [Architecture](docs/design.md) · [MIT license](LICENSE)

Point an OpenAI Chat Completions client at a local endpoint and keep your NVIDIA API keys on the proxy. This single Rust process balances requests across keys, applies per-key rate limits, and can switch to a configured backup model if the primary retires or fails. It includes a dashboard, Prometheus metrics, and live configuration reloads.

Use it on a workstation or a single shared server. Model inference runs on NVIDIA's hosted service. No local GPU, database, or frontend build is required. This independent community project is unaffiliated with NVIDIA.

Already have a packaged build? Follow the [binary quick start](docs/binary.md) for checksums and Windows, Linux or macOS instructions.

## Build and try it without an API key

Install [stable Rust and Cargo](https://rustup.rs/). The demo uses only the Python 3.11+ standard library. Run these commands in Bash or Zsh.

```bash
git clone https://github.com/JohnPengC/nvidia-key-proxy.git
cd nvidia-key-proxy
cargo build --release --locked
python3 scripts/demo.py --serve --port 18888
```

The script starts a temporary local upstream and the release binary. It checks prompt rejection, automatic failover from a simulated HTTP 410, streaming completion and dashboard counters. Open the [demo dashboard](http://127.0.0.1:18888/dashboard) and try this in a second terminal.

```bash
curl -i http://127.0.0.1:18888/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"my-chat","messages":[{"role":"user","content":"Hello"}]}'
```

Look for `X-Proxy-Model: demo/backup` and `Hello from the local backup.` Press Ctrl+C to stop the demo. Omit `--serve` for an automated smoke test.

## Connect to NVIDIA

Get an API key from the [NVIDIA API Catalog](https://build.nvidia.com/explore/discover). Use the example below from a fresh clone. Input is hidden. Separate multiple keys with commas.

```bash
cp -n config.toml.example config.toml
printf 'NVIDIA key(s): '
read -rs NVIDIA_KEYS
echo
export NVIDIA_KEYS
./target/release/nvidia-key-proxy --validate
./target/release/nvidia-key-proxy --check-config
```

The first check is local. The second queries the model catalog. Edit the `my-chat` mapping in `config.toml` if the target is missing. To test inference explicitly, add `--probe` after `--check-config`. It uses the first key for one real chat per distinct target, including backups, with up to 128 output tokens each.

```bash
./target/release/nvidia-key-proxy
```

In a second terminal, wait for `/health` to return 204, then send a real chat request. This consumes upstream quota.

```bash
curl -i http://127.0.0.1:8888/health
curl -N http://127.0.0.1:8888/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"my-chat","stream":true,"max_tokens":128,"messages":[{"role":"user","content":"Say hello."}]}'
```

The sample sends `my-chat` and `my-reasoning` to GLM. Choose `qwen-fast` for a direct Qwen request. Failover is opt-in. The aliases control routing and leave the model’s reasoning settings unchanged.

Set the SDK base URL to `http://127.0.0.1:8888/v1`, model to `my-chat`, and key to `local` for the default loopback setup. With front-door authentication enabled, use the proxy bearer token instead. Keep the upstream `base_url` free of `/v1`. The Responses and Anthropic Messages APIs are unsupported.

## Check a route and verify model capabilities

Preview the candidate order, exclusion reasons, limits and retry budget offline. No credentials are required for this command.

```bash
./target/release/nvidia-key-proxy --explain-route my-chat --requires tools,streaming --prompt-tokens 12000
```

The next command sends up to two real requests using synthetic inputs. Select any of `text,stream,tools,json,schema,long`. The long check uses about 30,000 characters of input. Choose a key with `--key-index` (1-based) or change the 120-second deadline with `--probe-timeout-seconds`. The JSON report contains timings and token counts when available. Inconclusive checks stay unknown. No configuration is changed.

```bash
./target/release/nvidia-key-proxy --check-config --probe --model my-chat --checks stream,tools --max-probe-requests 2 --json
```

## Operations

- A catalog 429 or `Retry-After` pauses inference probes for this run. If any requested probe is skipped, the CLI exits with code 1 and reports `complete=false` and `ok=false`.
- Open the [dashboard](http://127.0.0.1:8888/dashboard) or scrape `/metrics`. Dashboard data requires the admin token when configured, then the front-door token when enabled. Without either, access is restricted to a loopback listener and local connections.
- After enabling the backup chain, uncomment the `[alias_fallback_timeout_seconds]` table and both entries. Use `my-chat` for everyday tasks (30 seconds for GLM headers) and `my-reasoning` for complex work (180 seconds). Retired backups and backups blocked on every active key do not trigger early cutover. Explicit positive model deadlines still apply. Use `--explain-route` to check the effective window.
- Optional `[slow_model]` settings in the sample let repeated slow headers temporarily route traffic to a compatible backup. After cooldown one normal request tests recovery. No extra probe is needed.
- The dashboard shows five-second median latency trends for headers and first text. Optional `[scheduled_probe]` sends one synthetic streaming chat per interval, cycling through the specified upstream IDs. It consumes quota, shares the proxy’s limits and is disabled by default.
- For slow responses, run a `stream` probe with `--model my-chat --json`. Compare `headers_ms`, `first_reasoning_ms` and `first_text_ms` from the same request. Retry with `--probe-reasoning-effort low` to compare GLM settings. Each run uses one inference and leaves proxy defaults unchanged.
- To enable failover, uncomment `[model_fallbacks]` and its example in the configuration. Use actual upstream IDs. Confirm that every candidate supports your tools, inputs and context length. Retries and model switches share a single budget. The proxy does not replay streams after delivery starts.
- Add a table such as `[model_capabilities."vendor/model"]` for a backup. Set any of `tools`, `images`, `audio`, `structured_output` or `streaming` to `false` to skip it for matching requests. Unset fields allow the attempt. This filter leaves the primary unchanged.
- HTTP 2xx and SSE outcomes are counted separately. Check `proxy_sse_outcomes_total` for completion markers, upstream errors, unconfirmed endings and interruptions. Reducing a concurrency cap counts streams already in progress. Explicit upstream cooldowns can exceed `cooldown.max_seconds`.
- Click a model on the dashboard for rolling 10-minute latency percentiles, stream outcomes and failover reasons. Set `model_header_timeout_seconds` by real model ID to override the header deadline, including for the final target.
- To share a budget across keys, set `qps_total` and `burst_total` under `[rate_limiter]`. Optional named groups use 1-based key positions in the effective key list. Limits are local to the server process.
- Both streaming and non-streaming responses use the applicable request timeout as an idle limit between reads. Removing a key wakes waiting requests so they can select another key. Existing streams continue.
- Save changes to aliases, keys, fallbacks, capability declarations, limits and timeouts to reload them within roughly two seconds. Invalid updates retain the last accepted configuration. Restart after changing authentication, listener or upstream address.
- Keep credentials and logs out of Git. Enable authentication and provide TLS before sharing the service. Key state is local to one process. Separate instances cannot coordinate an account-wide budget.

![Dashboard with simulated traffic](docs/images/dashboard.png)

[Security policy](SECURITY.md) · [Contributing](CONTRIBUTING.md) · [Issue tracker](https://github.com/JohnPengC/nvidia-key-proxy/issues)
