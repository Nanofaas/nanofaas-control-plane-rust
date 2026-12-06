"""Exercise the local NodeInformation route against the real Rust process."""

import argparse
import json
import os
from pathlib import Path
import sys
import time
from urllib import error, request

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "p2p-membership"))
from check_binary import BIND, process, ready, stop, two_ports


INFORMATION = "/v1/admin/p2p/information"
OPENER = request.build_opener(request.ProxyHandler({}))


def start(binary, management, api, *, admin, share_functions=False):
    return process(
        [
            binary,
            "--experimental-in-memory",
            f"--listen={BIND}:{api}",
            f"--management-listen={BIND}:{management}",
            "--nanofaas.p2p.enabled=true",
            "--nanofaas.p2p.node-id=rust-info",
            f"--nanofaas.p2p.external-host={BIND}",
            f"--nanofaas.p2p.admin.enabled={str(admin).lower()}",
            f"--nanofaas.p2p.share-functions={str(share_functions).lower()}",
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
    management, api = two_ports()
    with start(args.binary, management, api, admin=False) as server:
        ready(server, management)
        assert fetch(api, INFORMATION)[0] == 404
        stop(server)

    management, api = two_ports()
    with start(args.binary, management, api, admin=True) as server:
        ready(server, management)
        status, info = fetch(api, INFORMATION)
        assert status == 200 and info["nodeId"] == "rust-info"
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
                assert "not-shared-with-peers" not in json.dumps(info)
                assert "127.0.0.1" not in json.dumps(info)
                assert info["images"]["status"] == "DISABLED"
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("NodeInformation did not publish the registered function")
        stop(server)
    print("gate=404 disabled=empty catalog=sampled private-values=excluded")


if __name__ == "__main__":
    main()
