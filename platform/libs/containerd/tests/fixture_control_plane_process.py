#!/usr/bin/env python3
"""Exercise a compiled NanoFaaS binary inside the disposable native fixture."""

from contextlib import contextmanager
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from urllib.parse import quote, urlsplit


def request(port, method, path, expected, payload=None, *, host="127.0.0.1"):
    connection = http.client.HTTPConnection(host, port, timeout=30)
    try:
        headers = {"Content-Type": "application/json"} if payload is not None else {}
        data = json.dumps(payload) if payload is not None else None
        connection.request(method, path, data, headers)
        response = connection.getresponse()
        body = response.read()
        if response.status != expected:
            raise AssertionError(f"{method} {path}: expected {expected}, got {response.status}: {body!r}")
        return json.loads(body) if body else None
    finally:
        connection.close()


@contextmanager
def control_plane(binary, catalog, environment):
    with socket.socket() as api, socket.socket() as management:
        api.bind(("127.0.0.1", 0))
        management.bind(("127.0.0.1", 0))
        api_port = api.getsockname()[1]
        management_port = management.getsockname()[1]
    command = [
        binary, "--catalog-path", str(catalog),
        "--listen", f"127.0.0.1:{api_port}",
        "--management-listen", f"127.0.0.1:{management_port}",
    ]
    with tempfile.TemporaryFile() as logs:
        process = subprocess.Popen(command, env=environment, stdout=logs, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 10
            while True:
                if process.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("control plane did not become ready")
                try:
                    health = request(management_port, "GET", "/actuator/health", 200)
                except OSError:
                    time.sleep(0.05)
                    continue
                assert health == {"status": "UP"}
                break
            yield api_port
            process.terminate()
            assert process.wait(timeout=10) == 0
        except Exception:
            logs.seek(0)
            print(logs.read().decode(errors="replace"), end="")
            raise
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()


def main():
    directory = Path(os.environ["NANOFAAS_NATIVE_CONTAINERD_DIR"])
    catalog = directory / "control-plane-catalog.json"
    state_directory = directory / "client-state"
    socket_path = directory / "containerd.sock"
    namespace = "nanofaas-test"
    inspector = os.environ.get("NANOFAAS_NATIVE_CONTAINERD_INSPECTOR")
    cni_cache = directory / "cni-cache"
    state_directory.mkdir()
    cni_cache.mkdir()
    environment = {
        key: os.environ[key]
        for key in ("PATH", "LD_LIBRARY_PATH")
        if key in os.environ
    }
    environment.update({
        "LANG": "C",
        "NANOFAAS_DEPLOYMENT_DEFAULTBACKEND": "containerd",
        "NANOFAAS_CONTAINERD_SOCKETPATH": str(socket_path),
        "NANOFAAS_CONTAINERD_NAMESPACE": namespace,
        "NANOFAAS_CONTAINERD_RUNTIMEBINARY": os.environ["NANOFAAS_NATIVE_CRUN"],
        "NANOFAAS_CONTAINERD_NETWORKNAME": "nanofaas-test",
        "NANOFAAS_CONTAINERD_CNIPLUGINDIRECTORY": os.environ["NANOFAAS_NATIVE_CNI"],
        "NANOFAAS_CONTAINERD_CNICONFIGDIRECTORY": os.environ["NANOFAAS_NATIVE_CNI_CONFIG"],
        "NANOFAAS_CONTAINERD_CNICACHEDIRECTORY": str(cni_cache),
        "NANOFAAS_CONTAINERD_STATEDIRECTORY": str(state_directory),
        "NANOFAAS_CONTAINERD_REGISTRYHOSTSDIRECTORY": str(directory / "registry-hosts"),
        "NANOFAAS_CONTAINERD_CGROUPSPATH": os.environ["NANOFAAS_NATIVE_CGROUP"],
        "NANOFAAS_CONTAINERD_SYSTEMDCGROUP": "false",
    })
    binary = os.environ["NANOFAAS_NATIVE_CONTROL_PLANE_BINARY"]
    one_shot = os.environ.get("NANOFAAS_NATIVE_ONE_SHOT_PROCESS") == "1"
    name = "native-process"
    base = f"/v1/functions/{name}"

    def counts(port, replicas):
        status = request(port, "GET", base + "/replicas", 200)
        assert status == {"name": name, "desiredReplicas": replicas, "readyReplicas": replicas}

    def invoke(port, seed):
        result = request(port, "POST", base + ":invoke", 200, {
            "input": {"iterations": 0, "working_set_bytes": 0, "seed": seed},
        })
        assert result["status"] == "success" and result["output"] == seed
        return result["executionId"]

    def wait_for_release(endpoint, execution):
        address = urlsplit(endpoint)
        deadline = time.monotonic() + 5
        while True:
            status = request(address.port, "GET", "/runtime/status", 200, host=address.hostname)
            assert status["physicalReleaseProof"] is True
            receipt = request(
                address.port, "GET", "/runtime/executions/" + quote(execution, safe=""),
                200, host=address.hostname,
            )
            if receipt["state"] == "RELEASED" and status["activeHandlers"] == 0:
                assert receipt["executionId"] == execution and receipt["dispatchAttempt"] == "1"
                assert receipt["incarnation"] == status["incarnation"] and receipt["handlerStarted"]
                return
            assert time.monotonic() < deadline, receipt
            time.sleep(0.05)

    def deployment_metadata():
        [entry] = json.loads(catalog.read_text())["functions"]
        return entry["deploymentMetadata"]

    def identities():
        record = json.loads(deployment_metadata()["deploymentObjects"]["containerdAttemptRecord"])
        assert record["version"] == 2 and record["intent"] == "desired"
        return {index: attempt["identity"] for index, attempt in record["attempts"].items()}

    def live_attempts(expected_ids):
        if inspector is None:
            return {}
        output = subprocess.check_output(
            [inspector, str(socket_path), namespace, "--json"], timeout=10,
        )
        containers = json.loads(output)["containers"]
        pids = {item["id"]: item["pid"] for item in containers if item["running"]}
        assert len(containers) == len(pids) and set(pids) == expected_ids, containers
        assert all(isinstance(pid, int) and pid > 0 for pid in pids.values()), pids
        assert len(set(pids.values())) == len(pids), pids
        return pids

    with control_plane(binary, catalog, environment) as port:
        function = {
            "name": name,
            "image": "registry.invalid/nanofaas/probe:sdk",
            "executionMode": "DEPLOYMENT",
            "timeoutMs": 30000,
            "concurrency": 1,
            "scalingConfig": {"minReplicas": 0, "maxReplicas": 2},
        }
        if one_shot:
            function["env"] = {
                "NANOFAAS_ONE_SHOT_PROFILE": "true",
                "NANOFAAS_MAX_CONCURRENT_HANDLERS": "1",
            }
        registered = request(port, "POST", "/v1/functions", 201, function)
        assert registered["deploymentBackend"] == "containerd"
        counts(port, 0)
        live_attempts(set())
        request(port, "PUT", base + "/replicas", 200, {"replicas": 2})
        counts(port, 2)
        execution = invoke(port, 23)
        if one_shot:
            wait_for_release(deployment_metadata()["effectiveEndpointUrl"], execution)
        created = identities()
        assert set(created) == {"1", "2"} and created["1"] != created["2"]
        initial_pids = live_attempts({attempt["containerId"] for attempt in created.values()})

    with control_plane(binary, catalog, environment) as port:
        counts(port, 2)
        assert identities() == created
        assert live_attempts(set(initial_pids)) == initial_pids
        execution = invoke(port, 24)
        if one_shot:
            wait_for_release(deployment_metadata()["effectiveEndpointUrl"], execution)
        request(port, "PUT", base + "/replicas", 200, {"replicas": 1})
        counts(port, 1)
        assert identities() == {"1": created["1"]}
        if inspector is not None:
            kept = created["1"]["containerId"]
            assert live_attempts({kept}) == {kept: initial_pids[kept]}
        if one_shot:
            request(port, "PUT", base + "/replicas", 200, {"replicas": 0})
            counts(port, 0)
            live_attempts(set())
            request(port, "PUT", base + "/replicas", 200, {"replicas": 1})
            counts(port, 1)
            assert identities()["1"] != created["1"]
            wait_for_release(deployment_metadata()["effectiveEndpointUrl"], invoke(port, 25))
        request(port, "DELETE", base, 204)
        assert request(port, "GET", "/v1/functions", 200) == []
        assert json.loads(catalog.read_text())["functions"] == []
        live_attempts(set())

    if inspector is not None:
        print("daemonInventoryVerified=true restartRetainsTaskPids=true")
    if one_shot:
        print("backend=containerd oneShot=true scale=0→2→1→0→1 restartRetainsIdentity=true invoke=200 delete=204")
    else:
        print("backend=containerd scale=0→2→1 restartRetainsIdentity=true invoke=200 delete=204")


if __name__ == "__main__":
    main()
