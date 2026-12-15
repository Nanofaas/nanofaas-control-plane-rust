#!/usr/bin/env python3
"""Independent local process check: acknowledged durability and failed-save isolation.

Uses only Python's standard library. No SDK changes, VM, or remote execution.
Run after building the server: python3 scripts/check_catalog_process_local.py
"""
import argparse
import concurrent.futures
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


def address():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{listener.getsockname()[1]}"


def call(addr, method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request("http://" + addr + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        response = urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=5)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        raw = response.read()
        return response.status, json.loads(raw) if raw else None


@contextlib.contextmanager
def server(binary, root):
    api, management = address(), address()
    while management == api:
        management = address()
    with (root / "server.log").open("wb") as log:
        process = subprocess.Popen([str(binary), "--listen", api, "--management-listen", management,
                                    "--catalog-path", str(root / "state" / "functions.json")],
                                   cwd=root, stdout=log, stderr=log,
                                   env={k: v for k, v in os.environ.items() if not k.startswith("NANOFAAS_")})
        try:
            deadline = time.monotonic() + 10
            while True:
                if process.poll() is not None:
                    raise AssertionError("server exited before readiness: " + (root / "server.log").read_text())
                try:
                    if call(management, "GET", "/actuator/health")[0] == 200:
                        break
                except (OSError, urllib.error.URLError):
                    pass
                if time.monotonic() >= deadline:
                    raise AssertionError("server did not become ready")
                time.sleep(0.025)
            yield api
        finally:
            # Intentional abrupt exit after acknowledged operations, not a
            # simulated power failure. Always reap our own child.
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


def spec(name):
    return {"name": name, "image": "unused", "executionMode": "EXTERNAL",
            "endpointUrl": "http://127.0.0.1:1/", "maxRetries": 0}


def check(binary):
    with tempfile.TemporaryDirectory(prefix="nanofaas-catalog-process-review-") as temporary:
        root = Path(temporary)
        expected = {f"review-{i}" for i in range(16)}
        with server(binary, root) as api:
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(lambda name: call(api, "POST", "/v1/functions", spec(name)), sorted(expected)))
            assert all(status == 201 for status, _ in results), results
        with server(binary, root) as api:
            status, records = call(api, "GET", "/v1/functions")
            assert status == 200 and {r["name"] for r in records} == expected, (status, records)
            catalog = root / "state" / "functions.json"
            original = catalog.read_bytes()
            for mode in ("LOCAL", "ECHO"):
                status, error = call(api, "POST", "/v1/functions", {**spec("invalid"), "executionMode": mode})
                assert status == 400 and error["error"] == "BAD_REQUEST", (mode, status, error)
                assert catalog.read_bytes() == original
            parent, backup = root / "state", root / "state-backup"
            before = (parent / "functions.json").read_bytes()
            parent.rename(backup)
            parent.write_text("force ENOTDIR for catalog save")
            try:
                # Identical bytes alone cannot prove a no-op avoided rewriting.
                # With storage unavailable, an empty PATCH must still succeed.
                status, body = call(api, "PATCH", "/v1/functions/review-0", {})
                assert status == 200 and body["name"] == "review-0", (status, body)
                status, error = call(api, "POST", "/v1/functions", spec("must-not-commit"))
                assert status == 503, (status, error)
                status, records = call(api, "GET", "/v1/functions")
                assert status == 200 and {r["name"] for r in records} == expected, (status, records)
                assert (backup / "functions.json").read_bytes() == before
            finally:
                parent.unlink()
                backup.rename(parent)
            status, body = call(api, "DELETE", "/v1/functions/review-0")
            assert status == 204, (status, body)
            expected.remove("review-0")
        with server(binary, root) as api:
            status, records = call(api, "GET", "/v1/functions")
            assert status == 200 and {r["name"] for r in records} == expected, (status, records)
        # A legacy entry must never silently select another transport or
        # cause the rest of the catalog to be replaced on startup.
        for mode in ("LOCAL", "ECHO"):
            snapshot = json.loads(original)
            snapshot["functions"][0]["spec"]["executionMode"] = mode
            saved = json.dumps(snapshot).encode()
            catalog.write_bytes(saved)
            try:
                with server(binary, root):
                    raise AssertionError(f"server accepted {mode}")
            except AssertionError as exc:
                assert "cannot parse function catalog" in str(exc) and mode in str(exc), exc
            assert catalog.read_bytes() == saved
    print("PASS: production rejects legacy and test modes without overwriting the catalog")
    print("PASS: 16 concurrent registrations survive abrupt restart; no-op avoids storage; failed save preserves disk/memory; deletion survives restart")
    with tempfile.TemporaryDirectory(prefix="nanofaas-catalog-recovery-review-") as temporary:
        root = Path(temporary)
        (root / "state").mkdir()
        backend = "missing-provider-" + "x" * 1000
        entry = {"spec": {**spec("managed"), "executionMode": "DEPLOYMENT"},
                 "deploymentMetadata": {"requestedExecutionMode": "DEPLOYMENT",
                    "effectiveExecutionMode": "DEPLOYMENT", "deploymentBackend": backend,
                    "deploymentObjects": {"deployment": "preserve-this-identifier"}, "desiredReplicas": 1}}
        catalog = root / "state" / "functions.json"
        catalog.write_text(json.dumps({"schemaVersion": 1, "functions": [entry]}))
        with server(binary, root) as api:
            status, body = call(api, "POST", "/v1/functions/managed:invoke", {"input": 1})
            assert status == 409 and body["error"] == "FUNCTION_APPLICATION_PENDING", (status, body)
            prefix = "Function 'managed' is unavailable while provider application is pending: "
            assert body["message"].startswith(prefix), body
            # Java bounds reported reason to512 while preserving the complete
            # provider recovery identifiers. ASCII avoids UTF16 ambiguity.
            assert len(body["message"][len(prefix):]) <= 512, "unbounded reported provider reason"
            status, body = call(api, "POST", "/v1/functions", spec("unrelated"))
            assert status == 201, (status, body)
            recovered = next(item for item in json.loads(catalog.read_text())["functions"]
                             if item["spec"]["name"] == "managed")
            assert recovered["deploymentMetadata"]["deploymentBackend"] == backend
            assert recovered["deploymentMetadata"]["deploymentObjects"] == {"deployment": "preserve-this-identifier"}
    print("PASS: bounded unavailable reason preserves complete recovery metadata")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-binary", default="target/debug/nanofaas-control-plane")
    args = parser.parse_args()
    check(Path(args.server_binary).resolve(strict=True))
