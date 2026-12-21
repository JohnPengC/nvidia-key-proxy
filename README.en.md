# NVIDIA Key Proxy

[中文](README.md) · [Binary quick start](docs/binary.md) · [Security](SECURITY.md) · [Contributing](CONTRIBUTING.md)

One local Chat Completions endpoint for a pool of authorized NVIDIA API keys. The client picks the model. The proxy balances load, tracks shared quotas and cools down rate-limited keys. Retries preserve the requested model ID. A single Rust binary serves the API and dashboard. No database or local GPU is needed.

**Upgrading from v0.1.0** Start with the new example file. Move aliases and model failover to your client, use upstream model IDs and replace the old timeout fields with the `[timeout]` table. Unknown TOML fields fail validation. For the previous release use [the matching guide](https://github.com/JohnPengC/nvidia-key-proxy/tree/v0.1.0).

## Try it offline

With stable Rust and Python 3.11+, run the local simulation. Open the [demo dashboard](http://127.0.0.1:18888/dashboard) and press Ctrl+C when finished. The demo checks a local 413, a simulated 429 followed by a successful retry with a different key, and a complete SSE stream.

```bash
cargo build --release --locked
python3 scripts/demo.py --serve --port 18888
```

## Connect a client

Copy [config.toml.example](config.toml.example) to `config.toml` and set `keys` to an array of authorized credentials. Alternatively supply a comma-separated `NVIDIA_KEYS` environment variable. It takes precedence over the file. Never commit credentials.

```bash
./target/release/nvidia-key-proxy --check-config
./target/release/nvidia-key-proxy --check-keys
./target/release/nvidia-key-proxy
```

The first command is offline. The optional second command checks catalog access for each key. It cannot confirm inference permissions. In another terminal list models and send a request with an available ID. Inference uses quota.

```bash
curl http://127.0.0.1:8888/v1/models
curl -N http://127.0.0.1:8888/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"nvidia/nemotron-3.5-super-vl-120b-a12b","messages":[{"role":"user","content":"Hello"}],"stream":true,"max_tokens":512}'
```

Use `http://127.0.0.1:8888/v1` with an OpenAI Chat Completions client or Magpie. Under the default loopback settings a placeholder client key such as `local` is sufficient. For Claude Code keep Magpie as the Anthropic protocol adapter. This proxy does not implement Messages or Responses.

## Operational behavior

- Respect upstream account and quota rules. Declare shared quotas under `[rate_limiter.groups.team]` using one-based `key_indices`, `qps` and `burst`. Keys outside groups are treated as independent. A 429 cools the affected group and permits bounded retries on other available credentials.
- Default timeouts are 10 seconds for connecting, 30 for headers, 60 for first meaningful SSE content, 90 for idle streams and 300 total across attempts. Heartbeats do not count as content. Streams are never replayed after delivery begins.
- By default, only HTTP 429 and HTTP 401 without `Retry-After` can trigger a key switch after dispatch. Timeouts, disconnects and server errors do not trigger automatic retries by default. Set `max_retries = 0` under `[retry]` to disable all upstream retries.
- Edit keys, retries and request deadlines in place. Connection settings, authentication and rate policies require a restart. An invalid edit leaves the last valid configuration running.
- Open the [dashboard](http://127.0.0.1:8888/dashboard) for masked key state, active requests, recent errors, per-model latency, reported token usage, upstream 429s, timeouts by stage and configuration reloads. Restrict access and enable authentication before exposing the proxy beyond loopback.

The catalog includes non-chat models. See the [33-model direct and proxy comparison](docs/model-check.md) for a dated snapshot. The model table counts attempts without response headers separately from HTTP errors.

[Mobile layout](docs/images/mobile.png) · [Model latency](docs/images/model-health.png)

![Local simulation](docs/images/dashboard.png)

Community project, unaffiliated with NVIDIA. [MIT license](LICENSE).
