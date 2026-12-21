#!/usr/bin/env python3
"""Run the release binary against a local, deterministic NVIDIA stand-in."""

import argparse
import http.client
import http.server
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time

BINARY = Path(__file__).resolve().parents[1] / "target" / "release" / (
    "nvidia-key-proxy.exe" if os.name == "nt" else "nvidia-key-proxy"
)
LOOPBACK = "127.0.0.1"


class LocalCatalog(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, body, mime="application/json"):
        data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.reply(200, {"object": "list", "data": [{"id": "demo/backup", "object": "model"}]})

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        model = req.get("model")
        self.server.calls.append(model)
        if model == "demo/primary":
            return self.reply(410, {"error": {"message": "Simulated retirement"}})
        if model != "demo/backup":
            return self.reply(404, {"error": {"message": "Use my-chat"}})
        answer = {"role": "assistant", "content": "Hello from the local backup."}
        if req.get("stream"):
            if "你好" in req["messages"][0].get("content", ""):
                answer["content"] = "你好"
            chunk = {"model": model, "choices": [{"index": 0, "delta": answer}]}
            return self.reply(200, f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n",
                              "text/event-stream")
        self.reply(200, {"id": "local", "object": "chat.completion", "model": model,
                         "choices": [{"index": 0, "message": answer, "finish_reason": "stop"}]})


def request(port, path="/health", payload=None):
    conn = http.client.HTTPConnection(LOOPBACK, port, timeout=5)
    try:
        body = json.dumps(payload) if payload else None
        conn.request("POST" if body else "GET", path, body, {"Content-Type": "application/json"})
        response = conn.getresponse()
        return response.status, response.headers, response.read()
    finally:
        conn.close()


def verify(port, upstream, only_limit):
    path = "/v1/chat/completions"
    body = {"model": "my-chat", "messages": [{"role": "user", "content": "x" * 1024}]}
    status, _, raw = request(port, path, body)
    if (status != 413 or json.loads(raw)["error"]["code"] != "prompt_tokens_exceeds_ceiling"
            or upstream.calls):
        raise RuntimeError("Expected a local 413 and zero upstream POSTs")
    print("PASS  413 | upstream POSTs = 0")
    if only_limit:
        return
    body["messages"][0]["content"] = "Hello"
    status, headers, raw = request(port, path, body)
    if (status != 200 or headers.get("X-Proxy-Failover") != "1"
            or json.loads(raw)["model"] != "demo/backup"
            or upstream.calls != ["demo/primary", "demo/backup"]):
        raise RuntimeError("Unexpected model selection")
    print("PASS  my-chat -> demo/primary (410) -> demo/backup (200)")
    status, _, raw = request(port, path, dict(body, stream=True))
    if status != 200 or b"data: [DONE]" not in raw or upstream.calls[2:] != ["demo/backup"]:
        raise RuntimeError("SSE or retirement cache check failed")
    status, _, raw = request(port, "/dashboard/api")
    stats = json.loads(raw)["stats"] if status == 200 else {}
    if stats.get("failovers") != 2 or stats.get("sse", {}).get("completed") != 1:
        raise RuntimeError("Unexpected monitoring data")
    print("PASS  SSE [DONE] | cached retirement | dashboard")


def run(serve=False, port=0, only_limit=False, *, binary=BINARY):
    if not binary.is_file():
        raise SystemExit("Build first: cargo build --release --locked")
    with socket.socket() as sock:
        sock.bind((LOOPBACK, port))
        port = sock.getsockname()[1]
    with tempfile.TemporaryDirectory() as folder, http.server.ThreadingHTTPServer(
        (LOOPBACK, 0), LocalCatalog
    ) as upstream:
        upstream.calls = []
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        config = Path(folder) / "config.toml"
        config.write_text(f"""listen_addr = "127.0.0.1:{port}"
base_url = "http://127.0.0.1:{upstream.server_port}"
allow_local_base_url = true
keys = ["nvapi-local-only"]
request_max_prompt_tokens = 128
empty_shell_no_retry_prompt_tokens = 128
[model_aliases]
my-chat = "demo/primary"
[model_fallbacks]
"demo/primary" = ["demo/backup"]
""", encoding="utf-8")
        env = {k: os.environ[k] for k in ("PATH", "SystemRoot") if k in os.environ}
        env.update(NVIDIA_CONFIG_PATH=str(config), FAILURE_LOG_DISABLE="1", RUST_LOG="error",
                   NVIDIA_KEYS="nvapi-local-only", NVIDIA_LISTEN_ADDR=f"127.0.0.1:{port}",
                   NVIDIA_BASE_URL=f"http://127.0.0.1:{upstream.server_port}")
        with subprocess.Popen([str(binary)], cwd=folder, env=env) as process:
            try:
                for _ in range(100):
                    if process.poll() is not None:
                        raise RuntimeError("Proxy exited. Check the selected port.")
                    try:
                        if request(port)[0] == 204:
                            break
                    except OSError:
                        pass
                    time.sleep(0.1)
                else:
                    raise RuntimeError("Proxy did not become ready")
                verify(port, upstream, only_limit)
                if not only_limit:
                    preview = subprocess.check_output(
                        [str(binary), "--explain-route", "my-chat", "--requires", "streaming",
                         "--prompt-tokens", "10", "--json"], cwd=folder, env=env)
                    if json.loads(preview)["order"] != ["demo/primary", "demo/backup"]:
                        raise RuntimeError("Offline routing preview did not match the sample")
                    report = subprocess.check_output(
                        [str(binary), "--check-config", "--probe", "--model", "demo/backup",
                         "--checks", "text,stream", "--max-probe-requests", "2", "--json"],
                        cwd=folder, env=env)
                    summary = json.loads(report)
                    if not summary["complete"] or not summary["ok"] or summary["sent_requests"] != 2:
                        raise RuntimeError("Unexpected number of simulated probes")
                    print("PASS  offline route preview | simulated text and stream probes")
                if serve:
                    print(f"Local demo: http://127.0.0.1:{port}/dashboard  (Ctrl+C to stop)", flush=True)
                    process.wait()
            except KeyboardInterrupt:
                pass
            finally:
                if process.poll() is None:
                    process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                upstream.shutdown()


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--serve", action="store_true", help="keep the local demo running")
    cli.add_argument("--port", type=int, default=0, help="loopback port, default: automatic")
    args = cli.parse_args()
    run(args.serve, args.port)
