#!/usr/bin/env python3
"""Local process check: function env insertion order through CLI, catalog and restart.

Uses only Python's standard library. Build both binaries first, then run:
    python3 scripts/check_environment_order_local.py
"""
import argparse
import contextlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

FORWARD_KEYS = ["Z_BASE", "A_USE", "M_USE"]
REVERSED_KEYS = ["M_USE", "A_USE", "Z_BASE"]


def address():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{listener.getsockname()[1]}"


def health(addr):
    request = urllib.request.Request("http://" + addr + "/actuator/health")
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            request, timeout=1
        ) as response:
            return response.status == 200
    except (OSError, urllib.error.URLError):
        return False


def clean_env(home):
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith("NANOFAAS_")}
    environment["HOME"] = str(home)
    return environment


@contextlib.contextmanager
def server(binary, root):
    api, management = address(), address()
    while management == api:
        management = address()
    with (root / "server.log").open("wb") as log:
        process = subprocess.Popen(
            [str(binary), "--listen", api, "--management-listen", management,
             "--catalog-path", str(root / "state" / "functions.json")],
            cwd=root,
            stdout=log,
            stderr=log,
            env=clean_env(root),
        )
        try:
            deadline = time.monotonic() + 10
            while True:
                if process.poll() is not None:
                    raise AssertionError(
                        "server exited before readiness: "
                        + (root / "server.log").read_text()
                    )
                if health(management):
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError("server did not become ready")
                time.sleep(0.025)
            yield "http://" + api
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


def cli(cli_binary, root, args):
    completed = subprocess.run(
        [str(cli_binary), *args],
        cwd=root,
        env=clean_env(root),
        text=True,
        capture_output=True,
        timeout=10,
    )
    if completed.returncode != 0:
        raise AssertionError(
            f"CLI failed ({completed.returncode}): {args}\n"
            f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
        )
    return completed.stdout


def apply(cli_binary, root, endpoint, spec_path):
    cli(cli_binary, root, ["--endpoint", endpoint, "fn", "apply", "-f", str(spec_path)])


def get(cli_binary, root, endpoint, name):
    output = cli(cli_binary, root, ["--endpoint", endpoint, "fn", "get", name])
    return json.loads(output)


def catalog_envs(root):
    catalog = json.loads((root / "state" / "functions.json").read_text())
    return {
        entry["spec"]["name"]: list(entry["spec"].get("env", {}).keys())
        for entry in catalog["functions"]
    }


def check(server_binary, cli_binary):
    with tempfile.TemporaryDirectory(prefix="nanofaas-env-order-review-") as temporary:
        root = Path(temporary)
        forward = root / "forward.json"
        forward.write_text(json.dumps({
            "name": "forward",
            "image": "unused",
            "executionMode": "EXTERNAL",
            "endpointUrl": "http://127.0.0.1:1/",
            "maxRetries": 0,
            "env": {
                "Z_BASE": "value",
                "A_USE": "$(Z_BASE)",
                "M_USE": "$(A_USE)",
            },
        }))
        reversed_spec = root / "reversed.yaml"
        reversed_spec.write_text(
            "name: reversed\n"
            "image: unused\n"
            "executionMode: EXTERNAL\n"
            "endpointUrl: http://127.0.0.1:1/\n"
            "maxRetries: 0\n"
            "env:\n"
            "  M_USE: $(A_USE)\n"
            "  A_USE: $(Z_BASE)\n"
            "  Z_BASE: value\n"
        )

        with server(server_binary, root) as endpoint:
            apply(cli_binary, root, endpoint, forward)
            apply(cli_binary, root, endpoint, reversed_spec)

        saved = catalog_envs(root)
        assert saved["forward"] == FORWARD_KEYS, saved
        assert saved["reversed"] == REVERSED_KEYS, saved

        with server(server_binary, root) as endpoint:
            assert list(get(cli_binary, root, endpoint, "forward")["env"].keys()) == FORWARD_KEYS
            assert list(get(cli_binary, root, endpoint, "reversed")["env"].keys()) == REVERSED_KEYS

    print(
        "PASS: CLI JSON/YAML submission, catalog save, process restart and GET "
        "preserve forward and reversed function env insertion order"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-binary", default="target/debug/nanofaas-control-plane")
    parser.add_argument("--cli-binary", default="target/debug/nanofaas")
    args = parser.parse_args()
    check(
        Path(args.server_binary).resolve(strict=True),
        Path(args.cli_binary).resolve(strict=True),
    )
