#!/usr/bin/env python3
"""Verify selected external queue/autoscaler modules and exercise them over HTTP."""

from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[2]
VERSION = "0.1.0"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def request(url: str, method: str = "GET", body: object | None = None) -> tuple[int, bytes]:
    data = None if body is None else json.dumps(body).encode()
    req = Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urlopen(req, timeout=1) as response:
            return response.status, response.read()
    except HTTPError as error:
        return error.code, error.read()


def wait_ready(url: str, process: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"control plane exited during startup with {process.returncode}")
        try:
            status, _ = request(url + "/openapi.yaml")
            if status == 200:
                return
        except (URLError, TimeoutError, OSError):
            pass
        time.sleep(0.1)
    raise TimeoutError("control plane did not become ready")


def main() -> None:
    queue = (ROOT / "tests/external/redis-queue").resolve()
    autoscaler = (ROOT / "tests/external/autoscaler").resolve()
    with tempfile.TemporaryDirectory(prefix="nanofaas-external-verify-") as temporary:
        temp = Path(temporary)
        selection = temp / "module-sources.json"
        selection.write_text(json.dumps([
            {"id": "redis-queue", "path": str(queue), "package": "nanofaas-redis-queue", "version": VERSION},
            {"id": "autoscaler", "path": str(autoscaler), "package": "nanofaas-external-autoscaler", "version": VERSION},
        ]) + "\n")
        output = temp / "build"
        subprocess.run([
            "cargo", "run", "--locked", "-p", "xtask", "--",
            "build", "--module-sources-file", str(selection), "--verify",
            "--profile", "dev", "--output", str(output),
        ], cwd=ROOT, check=True)

        manifest = json.loads((output / "artifact-manifest.json").read_text())
        identities = sorted([
            f"redis-queue@{queue}", f"autoscaler@{autoscaler}",
        ])
        assert manifest["requestedModules"] == identities, manifest["requestedModules"]
        assert manifest["effectiveModules"] == identities, manifest["effectiveModules"]
        assert manifest["moduleSources"] == [
            {
                "id": "autoscaler",
                "origin": str(autoscaler),
                "version": VERSION,
                "revision": manifest["moduleSources"][0]["revision"],
            },
            {
                "id": "redis-queue",
                "origin": str(queue),
                "version": VERSION,
                "revision": manifest["moduleSources"][1]["revision"],
            },
        ], manifest["moduleSources"]
        for source in manifest["moduleSources"]:
            assert len(source["revision"]) == 64, source

        api_port, management_port = free_port(), free_port()
        api = f"http://127.0.0.1:{api_port}"
        log_path = temp / "control-plane.log"
        with log_path.open("wb") as log, socket.socket() as upstream:
            # A single slow invocation holds the one available lease. Later
            # requests must queue and cause the fork to request more replicas.
            upstream.bind(("127.0.0.1", 0))
            upstream.listen(1)
            upstream.settimeout(5)
            process = subprocess.Popen([
                str(output / "nanofaas-control-plane"),
                "--experimental-in-memory",
                "--listen", f"127.0.0.1:{api_port}",
                "--management-listen", f"127.0.0.1:{management_port}",
                "--nanofaas.scheduler.strategy=redis-queue",
            ], cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
            try:
                wait_ready(api, process)
                status, body = request(api + "/v1/functions", "POST", {
                    "name": "external-demo",
                    "image": "fixture:latest",
                    "executionMode": "EXTERNAL",
                    "endpointUrl": f"http://127.0.0.1:{upstream.getsockname()[1]}/invoke",
                    "concurrency": 1,
                    "queueSize": 8,
                    "maxRetries": 0,
                })
                assert status == 201, body.decode(errors="replace")
                def enqueue():
                    status, body = request(api + "/v1/functions/external-demo:enqueue", "POST", {
                        "input": {"queued": True},
                    })
                    assert status == 202, body.decode(errors="replace")
                    accepted = json.loads(body)
                    assert accepted.get("status") == "queued", accepted

                enqueue()
                connection, _ = upstream.accept()
                with connection:
                    connection.settimeout(5)
                    assert connection.recv(4096).startswith(b"POST /invoke ")
                    enqueue()
                    enqueue()

                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    if process.poll() is not None:
                        raise RuntimeError(f"control plane exited with {process.returncode}")
                    log.flush()
                    text = log_path.read_text(errors="replace")
                    if "NANOFAAS_EXTERNAL_SCALE function=external-demo replicas=2" in text:
                        break
                    time.sleep(0.1)
                else:
                    raise TimeoutError("external autoscaler target was not called after enqueue")
            finally:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)

        text = log_path.read_text(errors="replace")
        marker = next(line for line in text.splitlines() if "NANOFAAS_EXTERNAL_SCALE function=external-demo replicas=2" in line)
        print(f"HTTP enqueue reached the external FIFO and simulated scale target: {marker}")
        print(f"verified manifest: {output / 'artifact-manifest.json'}")


if __name__ == "__main__":
    main()
