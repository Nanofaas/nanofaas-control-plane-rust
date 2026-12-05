#!/usr/bin/env python3
"""Verify a local forecasting WASM release and report its startup footprint."""

import argparse
import hashlib
import http.client
import json
import pathlib
import socket
import subprocess
import sys
import tempfile
import time

required = {"forecasting", "forecasting-wasm", "runtime-config"}
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("artifact", type=pathlib.Path)
parser.add_argument("--modules", default=",".join(sorted(required)),
                    help="exact comma-separated module set expected in the artifact")
parser.add_argument("--docker-socket", type=pathlib.Path,
                    help="explicit disposable local Docker socket for a Docker profile")
args = parser.parse_args()
expected = sorted(args.modules.split(","))
if not required.issubset(expected):
    parser.error("--modules must include forecasting, forecasting-wasm and runtime-config")
environment = {"PATH": "/usr/bin:/bin", "LANG": "C"}
docker_profile = "container-deployment-provider" in expected
if docker_profile:
    if args.docker_socket is None or not args.docker_socket.is_socket():
        parser.error("the Docker profile requires --docker-socket pointing to a local socket")
    environment["DOCKER_HOST"] = f"unix://{args.docker_socket.resolve()}"
artifact = args.artifact.resolve()
binary = artifact / "nanofaas-control-plane"
manifest = json.loads((artifact / "artifact-manifest.json").read_text())
with binary.open("rb") as stream:
    assert hashlib.file_digest(stream, "sha256").hexdigest() == manifest["binarySha256"]
assert manifest["requestedModules"] == manifest["effectiveModules"] == expected

with socket.socket() as api, socket.socket() as management:
    api.bind(("127.0.0.1", 0))
    management.bind(("127.0.0.1", 0))
    api_port, management_port = api.getsockname()[1], management.getsockname()[1]

def request(port, method, path, payload=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
    try:
        headers = {"Content-Type": "application/json"} if payload is not None else {}
        connection.request(method, path, None if payload is None else json.dumps(payload), headers)
        response = connection.getresponse()
        return response.status, json.loads(response.read())
    finally:
        connection.close()

command = [
    str(binary), "--experimental-in-memory",
    "--listen", f"127.0.0.1:{api_port}",
    "--management-listen", f"127.0.0.1:{management_port}",
    "--nanofaas.forecasting.enabled=true", "--nanofaas.forecasting.node-id=edge",
    "--nanofaas.forecasting.window=10s", "--nanofaas.forecasting.max-age=1m",
    "--nanofaas.forecasting.provider=holt_wasm", "--nanofaas.admin.runtime-config.enabled=true",
]
if docker_profile:
    command.append("--nanofaas.container-local.runtime-adapter=docker-java")
with tempfile.TemporaryFile() as log:
    child = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=environment)
    try:
        deadline = time.monotonic() + 5
        while True:
            try:
                status, health = request(management_port, "GET", "/actuator/health")
                if status == 200 and health == {"status": "UP"}:
                    break
            except OSError:
                pass
            if child.poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError("release did not become ready")
            time.sleep(0.02)

        if "build-metadata" in expected:
            status, metadata = request(api_port, "GET", "/modules/build-metadata")
            assert status == 200 and metadata["modules"] == expected
            assert metadata["revision"] == manifest["sourceCommit"] and metadata["dirty"] is False

        root = "/v1/admin/runtime-config"
        status, snapshot = request(api_port, "GET", root)
        assert status == 200 and snapshot["revision"] == 0
        assert snapshot["namespaces"]["forecasting"]["provider"] == "holt_wasm"
        for revision, provider in enumerate(("ewma", "holt_wasm")):
            status, patch = request(api_port, "PATCH", root + "/forecasting", {
                "expectedRevision": revision, "values": {"provider": provider}
            })
            assert status == 200 and patch["revision"] == revision + 1
            status, snapshot = request(api_port, "GET", root)
            assert status == 200 and snapshot["namespaces"]["forecasting"]["provider"] == provider

        status, trace = request(api_port, "GET", "/v1/admin/forecasting/trace")
        assert status == 200 and trace["revision"] == 0
        process_status = pathlib.Path(f"/proc/{child.pid}/status").read_text()
        peak_kib = int(next(line.split()[1] for line in process_status.splitlines() if line.startswith("VmHWM:")))
        child.terminate()
        assert child.wait(timeout=5) == 0
        print(json.dumps({
            "sourceCommit": manifest["sourceCommit"],
            "binaryBytes": binary.stat().st_size,
            "binarySha256": manifest["binarySha256"],
            "peakRssBytes": peak_kib * 1024,
            "effectiveModules": manifest["effectiveModules"],
            "runtimeConfigProviders": ["holt_wasm", "ewma", "holt_wasm"],
            "revision": 2, "exitCode": 0,
        }, indent=2))
    except Exception:
        log.seek(0)
        sys.stderr.buffer.write(log.read())
        raise
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
