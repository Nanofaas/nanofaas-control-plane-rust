"""Exercise the local NodeInformation route against the real Rust process."""

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from urllib import error, request

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "p2p-membership"))
from check_binary import BIND, process, ready, stop, two_ports


INFORMATION = "/v1/admin/p2p/information"
OPENER = request.build_opener(request.ProxyHandler({}))


def start(binary, management, api, *, admin, enabled=True, share_functions=False, state_file=None):
    storage = [] if state_file is None else [f"--nanofaas.p2p.state-file={state_file}"]
    return process(
        [
            binary,
            "--experimental-in-memory",
            f"--listen={BIND}:{api}",
            f"--management-listen={BIND}:{management}",
            f"--nanofaas.p2p.enabled={str(enabled).lower()}",
            "--nanofaas.p2p.node-id=rust-info",
            f"--nanofaas.p2p.external-host={BIND}",
            f"--nanofaas.p2p.admin.enabled={str(admin).lower()}",
            f"--nanofaas.p2p.share-functions={str(share_functions).lower()}",
            *storage,
        ],
        env={key: value for key, value in os.environ.items() if not key.startswith("NANOFAAS_")},
    )


def fetch(api, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    message = request.Request(
        f"http://{BIND}:{api}{path}",
        data=data,
        headers={} if data is None else {"Content-Type": "application/json"},
    )
    try:
        with OPENER.open(message, timeout=1) as response:
            return response.status, json.load(response)
    except error.HTTPError as response:
        return response.code, None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    args = parser.parse_args()
    for admin, enabled in ((False, True), (True, False)):
        management, api = two_ports()
        with start(args.binary, management, api, admin=admin, enabled=enabled) as server:
            ready(server, management)
            assert fetch(api, INFORMATION)[0] == 404
            stop(server)

    management, api = two_ports()
    with start(args.binary, management, api, admin=True) as server:
        ready(server, management)
        status, info = fetch(api, INFORMATION)
        assert status == 200 and info["nodeId"] == "rust-info"
        assert fetch(management, INFORMATION)[0] == 404
        assert all(info[k]["status"] == "DISABLED" for k in ("functions", "images", "resources"))
        stop(server)

    management, api = two_ports()
    with start(args.binary, management, api, admin=True, share_functions=True) as server:
        ready(server, management)
        status, _ = fetch(api, "/v1/functions", {
            "name": "edge-echo",
            "image": "local/example:edge",
            "executionMode": "EXTERNAL",
            "endpointUrl": "http://127.0.0.1:5000/",
            "env": {"FIXTURE_PRIVATE_VALUE": "not-shared-with-peers"},
        })
        assert status in (200, 201)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            status, info = fetch(api, INFORMATION)
            assert status == 200
            functions = info["functions"]
            if functions.get("data"):
                assert functions["status"] == "AVAILABLE"
                assert functions["data"][0]["name"] == "edge-echo"
                assert 0 <= functions["ageMillis"] <= 15_000
                assert "not-shared-with-peers" not in json.dumps(info)
                assert "127.0.0.1" not in json.dumps(info)
                assert info["images"]["status"] == "DISABLED"
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("NodeInformation did not publish the registered function")
        stop(server)
    with tempfile.TemporaryDirectory() as directory:
        state_file = Path(directory) / "p2p.yaml"
        state_file.write_text(
            "config:\n  shareFunctions: false\n  shareImages: true\n  shareResources: true\n"
            "state:\n  overrides:\n    shareImages: false\n",
            encoding="utf-8",
        )
        management, api = two_ports()
        with start(args.binary, management, api, admin=True, share_functions=True,
                   state_file=state_file) as server:
            ready(server, management)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                status, info = fetch(api, INFORMATION)
                assert status == 200
                assert info["functions"]["status"] == "DISABLED"
                assert info["images"]["status"] == "DISABLED"
                if info["resources"]["status"] == "PARTIAL":
                    assert info["resources"]["data"]["functions"] == []
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("NodeInformation did not apply file-based resource sharing")
            stop(server)
    print("gates=404 management=404 disabled=empty catalog=sampled private-values=excluded yaml=precedence")


if __name__ == "__main__":
    main()
