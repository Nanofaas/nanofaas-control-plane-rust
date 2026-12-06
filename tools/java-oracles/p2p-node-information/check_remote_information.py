"""Check Rust's periodic NodeInformation polling against the original Java peer."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from check_admin_information import BIND, fetch, ready, stop, two_ports
from check_binary import java_line


def start(binary, management, api, seed, *, state=None, admin=True, node_id=None):
    command = [
        binary,
        "--experimental-in-memory",
        f"--listen={BIND}:{api}",
        f"--management-listen={BIND}:{management}",
        "--nanofaas.p2p.enabled=true",
        f"--nanofaas.p2p.external-host={BIND}",
        f"--nanofaas.p2p.admin.enabled={str(admin).lower()}",
        f"--nanofaas.p2p.seeds={seed}",
    ]
    if node_id is not None:
        command.append(f"--nanofaas.p2p.node-id={node_id}")
    if state is not None:
        command.append(f"--nanofaas.p2p.state-file={state}")
    env = {key: value for key, value in os.environ.items() if not key.startswith("NANOFAAS_")}
    return subprocess.Popen(command, env=env)


def wait_for(api, path, expected):
    deadline = time.monotonic() + 16
    while time.monotonic() < deadline:
        status, response = fetch(api, path)
        if status == 200 and response["state"] == expected:
            return response
        time.sleep(0.1)
    raise RuntimeError(f"peer did not reach {expected}: {status}, {response}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("classpath")
    parser.add_argument("--check-latency", action="store_true")
    args = parser.parse_args()
    fixture = Path(__file__).with_name("wire.jsonl")
    expected = json.loads(fixture.read_text().splitlines()[0])
    path = "/v1/admin/p2p/peers/peer-a/information"
    command = [
        "java", "-Dreactor.netty.ioWorkerCount=2", "-Dio.netty.transport.noNative=true",
        "-cp", args.classpath,
        "it.unimib.datai.nanofaas.modules.p2pdiscovery.NodeInformationPublisherProbe",
        str(fixture),
    ]
    if args.check_latency:
        command.append("--gate-measurement")
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as java:
        try:
            event = java_line(java)
            assert event.startswith("READY "), event
            seed = event.removeprefix("READY ")
            management, api = two_ports()
            server = start(args.binary, management, api, seed)
            try:
                ready(server, management)
                assert fetch(api, "/v1/admin/p2p/peers/unknown/information")[0] == 404
                assert fetch(management, path)[0] == 404
                result = wait_for(api, path, "CURRENT")
                assert result["nodeId"] == "peer-a"
                assert result["information"]["sampledAt"] == expected["sampledAt"]
                assert result["information"]["functions"]["data"] == expected["functions"]["data"]
            finally:
                stop(server)
            with tempfile.TemporaryDirectory() as directory:
                state = Path(directory) / "p2p.yaml"
                state.write_text("config: {maxNeighbors: 0}\n", encoding="utf-8")
                management, api = two_ports()
                server = start(args.binary, management, api, seed, state=state)
                try:
                    ready(server, management)
                    result = wait_for(api, path, "INACTIVE")
                    assert not result.get("information")
                finally:
                    stop(server)
            if args.check_latency:
                with tempfile.TemporaryDirectory() as directory:
                    state = Path(directory) / "p2p.yaml"
                    state.write_text(
                        "config: {maxLatencyMs: 1000}\nstate: {coord: [1.0, 2.0, 3.0], coordError: 0.6}\n",
                        encoding="utf-8",
                    )
                    management, api = two_ports()
                    server = start(args.binary, management, api, seed, state=state, node_id="latency-rust")
                    try:
                        ready(server, management)
                        wait_for(api, path, "INACTIVE")
                        java.stdin.write("CHECK_RUST latency-rust\n")
                        java.stdin.flush()
                        assert java_line(java, limit=10) == "PONG32"
                        java.stdin.write("MEASURE\n")
                        java.stdin.flush()
                        result = wait_for(api, path, "CURRENT")
                        assert result["information"]["sampledAt"] == expected["sampledAt"]
                    finally:
                        stop(server)
                print("latency=unmeasured-inactive java-to-rust=restored-coordinate measured=selected")
            management, api = two_ports()
            server = start(args.binary, management, api, seed, admin=False)
            try:
                ready(server, management)
                assert fetch(api, path)[0] == 404
            finally:
                stop(server)
        finally:
            java.stdin.write("\n")
            java.stdin.flush()
            assert java.wait(timeout=8) == 0
    print("peer=java polling=current unknown=404 management=404 disabled-admin=404 policy=inactive")


if __name__ == "__main__":
    main()
