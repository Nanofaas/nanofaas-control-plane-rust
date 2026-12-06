"""Check announced invocation endpoints on the real Rust and original Java transport."""

import argparse
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "p2p-membership"))
from check_binary import BIND, java_line, process, ready, stop, two_ports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("classpath")
    args = parser.parse_args()
    uri = f"http://{BIND}:19092/invoke%20task"
    command = [
        "java", "-Dreactor.netty.ioWorkerCount=2", "-Dio.netty.transport.noNative=true",
        "-cp", args.classpath,
        "it.unimib.datai.nanofaas.modules.p2pdiscovery.EndpointPeerProbe", uri,
    ]
    with process(command, capture=True) as java:
        event = java_line(java)
        assert event.startswith("READY "), event
        seed = event.removeprefix("READY ")
        management, port = two_ports()
        variables = {key: value for key, value in os.environ.items() if not key.startswith("NANOFAAS_")}
        with process([
            args.binary,
            "--experimental-in-memory",
            f"--listen={BIND}:0",
            f"--management-listen={BIND}:{management}",
            "--nanofaas.p2p.enabled=true",
            "--nanofaas.p2p.node-id=rust-endpoint",
            f"--nanofaas.p2p.external-host={BIND}",
            f"--nanofaas.p2p.seeds={seed}",
            f"--nanofaas.p2p.port={port}",
            f"--nanofaas.p2p.invocation-uri={uri}",
        ], env=variables) as rust:
            ready(rust, management)
            assert java_line(java, limit=17) == "ENDPOINT rust-endpoint"
            stop(rust)
        assert java.wait(timeout=8) == 0
    print("announcements=bidirectional invocation-uri=preserved")


if __name__ == "__main__":
    main()
