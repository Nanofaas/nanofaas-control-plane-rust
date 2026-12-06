"""Check the real Rust process from a Java member using its normal request API."""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "p2p-membership"))
from check_binary import java_line, process, ready, start_server, stop, two_ports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("classpath")
    args = parser.parse_args()
    command = [
        "java",
        "-Dreactor.netty.ioWorkerCount=2",
        "-Dio.netty.transport.noNative=true",
        "-cp",
        args.classpath,
        "it.unimib.datai.nanofaas.modules.p2pdiscovery.NodeInformationPeerProbe",
    ]
    with process(command, capture=True) as java:
        event = java_line(java)
        assert event.startswith("READY "), f"unexpected Java startup event: {event}"
        management, peer = two_ports()
        seed = event.removeprefix("READY ")
        with start_server(args.binary, management, peer, enabled=True, seed=seed) as server:
            ready(server, management)
            event = java_line(java, limit=14)
            assert event == "INFORMATION rust-probe", f"unexpected Java result: {event}"
            stop(server)
        assert java.wait(timeout=8) == 0
    print("peer=joined-java request=correlated snapshot=decoded default-sharing=disabled")


if __name__ == "__main__":
    main()
