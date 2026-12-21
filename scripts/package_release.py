#!/usr/bin/env python3
"""Package only the native executable and explicit public files, then smoke-test the archive."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import tomllib

import demo

ROOT = Path(__file__).resolve().parents[1]
NAME = "nvidia-key-proxy"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", required=True)
    parser.add_argument("--tag")
    args = parser.parse_args()
    host = subprocess.check_output(["rustc", "--print", "host-tuple"], text=True).strip()
    if host != args.target:
        raise SystemExit(f"Expected native host {args.target}, found {host}")
    version = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["package"]["version"]
    if args.tag and args.tag != f"v{version}":
        raise SystemExit(f"Release tag must match Cargo.toml (v{version})")
    exe = NAME + (".exe" if os.name == "nt" else "")
    base = f"{NAME}-v{version}-{host}"
    output = ROOT / "target" / "dist"
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        stage = Path(tmp) / base
        stage.mkdir()
        shutil.copy2(ROOT / "target" / "release" / exe, stage / exe)
        for path in ("LICENSE", "config.toml.example", "docs/binary.md"):
            shutil.copy2(ROOT / path, stage)
        archive = Path(shutil.make_archive(str(output / base), "zip" if os.name == "nt" else "gztar",
                                           root_dir=tmp, base_dir=base))
        unpack = Path(tmp) / "unpack"
        shutil.unpack_archive(archive, unpack)
        package = unpack / base
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("NVIDIA_")}
        env.update(NVIDIA_CONFIG_PATH="config.toml.example", NVIDIA_KEYS="nvapi-local-smoke",
                   FAILURE_LOG_DISABLE="1")

        def run(*flags):
            return subprocess.check_output([str(package / exe), *flags], cwd=package, env=env,
                                           text=True, encoding="utf-8", timeout=15).strip()

        if run("--version") != f"{NAME} {version}":
            raise SystemExit("Executable version mismatch")
        run("--validate")
        if json.loads(run("--explain-route", "qwen-fast", "--json"))["order"] != ["qwen/qwen4-35b-a3b"]:
            raise SystemExit("Unexpected sample routing")
        demo.run(binary=package / exe)
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    (output / (archive.name + ".sha256")).write_bytes(f"{digest}  {archive.name}\n".encode())
    print(f"PASS  {archive.name}  {digest}")


if __name__ == "__main__":
    main()
