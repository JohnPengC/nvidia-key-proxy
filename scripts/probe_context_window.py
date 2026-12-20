#!/usr/bin/env python3
"""Estimate accepted prompt sizes. No network calls unless --live is supplied."""

import argparse
import os
from pathlib import Path
import json
import sys
import time
import urllib.request
import urllib.error

BASE = "https://integrate.api.nvidia.com/v1/chat/completions"


def load_key() -> str:
    # Match the proxy's environment precedence. .env loading is intentionally omitted.
    if "NVIDIA_KEYS" in os.environ:
        keys = os.environ["NVIDIA_KEYS"].split(",")
    else:
        import tomllib
        config = Path(os.environ.get("NVIDIA_CONFIG_PATH", "config.toml"))
        with config.open("rb") as f:
            keys = tomllib.load(f).get("keys", [])
    key = next((k.strip() for k in keys if k.strip()), None)
    if not key:
        raise SystemExit("Set NVIDIA_KEYS or supply keys in a local config.toml.")
    return key


def probe(key: str, model: str, approx_tokens: int) -> tuple[int, str]:
    # ASCII filler at ~4 chars/token → approx_tokens*4 chars. The upstream
    # tokenizer decides the real count; we label probes by our approximation
    # and record the API's own usage.prompt_tokens in the result.
    filler = "x" * (approx_tokens * 4)
    body = json.dumps(
        {
            "model": model,
            "messages": [{"role": "user", "content": filler}],
            "max_tokens": 1,
            "stream": False,
        }
    ).encode()
    req = urllib.request.Request(
        BASE,
        data=body,
        headers={
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=300) as resp:
            payload = json.loads(resp.read())
            usage = payload.get("usage") or {}
            pt = usage.get("prompt_tokens")
            # Detect the empty-shell degenerate case: HTTP 200 but no choices.
            n_choices = len(payload.get("choices") or [])
            tag = "OK" if n_choices else "EMPTY_SHELL"
            return resp.status, f"{tag} prompt_tokens={pt} choices={n_choices}"
    except urllib.error.HTTPError as e:
        return e.code, "HTTP error"
    except (ValueError, OSError, urllib.error.URLError) as e:
        return -1, type(e).__name__
    finally:
        print(f"  ({time.time() - t0:.1f}s)", file=sys.stderr)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model", help="real NVIDIA model ID, not a proxy alias")
    parser.add_argument("sizes", type=int, nargs="+", help="estimated prompt sizes, in tokens")
    parser.add_argument("--live", action="store_true",
                        help="send synthetic inputs directly to NVIDIA (consumes quota)")
    args = parser.parse_args()
    if any(size <= 0 for size in args.sizes):
        parser.error("sizes must be positive")
    print(f"model={args.model} calls<={len(args.sizes)} input_chars={4*sum(args.sizes)}")
    if not args.live:
        print("Dry run only. Add --live to send requests to NVIDIA.")
        return 0
    key = load_key()
    for size in args.sizes:
        status, info = probe(key, args.model, size)
        print(f"estimate={size} status={status} {info}")
        if status != 200 or not info.startswith("OK"):
            print("Stopped. This result alone cannot establish a context limit.")
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
