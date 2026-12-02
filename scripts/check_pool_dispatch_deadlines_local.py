#!/usr/bin/env python3
"""Check production TLS deadlines and socket release while the server is alive.

Run against a built core binary. Uses local sockets and child-only ephemeral
trust; does not change system trust or contact external endpoints.
"""
import argparse
import hashlib
import http.client
import json
from pathlib import Path
import tempfile
import time

from check_http_pool_tls_local import make_certificates, stalled_tls_fixture
from check_https_local import http_json, server


def invoke(port, name):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=25)
    try:
        connection.request("POST", f"/v1/functions/{name}:invoke",
                           json.dumps({"input": {"check": name}}),
                           {"Content-Type": "application/json", "X-Timeout-Ms": "24000"})
        response = connection.getresponse()
        return response.status, json.loads(response.read(1024 * 1024))
    finally:
        connection.close()


def verify(binary):
    results = []
    with tempfile.TemporaryDirectory(prefix="nanofaas-dispatch-deadlines-") as temporary:
        root = Path(temporary)
        make_certificates(root)
        for name, timeout_ms, status_expected, code, minimum, maximum in (
            ("handshake-deadline", 20000, 502, "EXTERNAL_ERROR", 9, 15),
            ("function-deadline", 200, 504, "EXTERNAL_TIMEOUT", .1, 5),
        ):
            with stalled_tls_fixture() as (upstream, snapshot):
                with server(binary, root, True) as api:
                    status, registration = http_json(api, "POST", "/v1/functions", {
                        "name": name, "image": "unused", "executionMode": "EXTERNAL",
                        "maxRetries": 0, "timeoutMs": timeout_ms,
                        "endpointUrl": f"https://localhost:{upstream}/",
                    })
                    assert status == 201, (name, status, registration)
                    started = time.monotonic()
                    status, answer = invoke(api, name)
                    elapsed = time.monotonic() - started
                    deadline = time.monotonic() + 2
                    while snapshot()["active"] and time.monotonic() < deadline:
                        time.sleep(.01)
                    sockets = snapshot()
                    alive_status, _ = http_json(api, "GET", "/v1/functions")
                    record = {"case": name, "status": status, "answer": answer,
                              "elapsedMs": round(elapsed * 1000),
                              "socketsBeforeServerExit": sockets,
                              "serverAliveStatus": alive_status}
                    # Preserve observations even when testing an older failing binary.
                    print(json.dumps(record), flush=True)
                    assert status == status_expected, record
                    assert answer["error"]["code"] == code, record
                    if code == "EXTERNAL_TIMEOUT":
                        assert answer["error"]["message"] == (
                            f"External request timed out after {timeout_ms}ms"), record
                    assert minimum <= elapsed <= maximum, record
                    assert sockets == {"accepted": 1, "active": 0, "peerEof": 1}, record
                    assert alive_status == 200, record
                    results.append(record)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    arguments = parser.parse_args()
    binary = arguments.binary.resolve(strict=True)
    with binary.open("rb") as artifact:
        digest = hashlib.file_digest(artifact, "sha256").hexdigest()
    print(json.dumps({"binary": str(binary), "sha256": digest}), flush=True)
    checks = verify(binary)
    print(json.dumps({"passed": len(checks)}))
