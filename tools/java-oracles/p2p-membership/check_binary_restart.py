"""Verify that the membership preview rejoins a Java seed using its state file."""

import argparse
import re
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from check_binary import BIND, LIMIT, java_line, process, ready, start_server, stop, two_ports


def wait_for_saved_peer(path, peer):
    deadline = time.monotonic() + LIMIT
    while time.monotonic() < deadline:
        saved = path.read_text(encoding="utf-8")
        if "java-anchor" in saved and peer in saved:
            assert "shareFunctions: true" in saved
            assert "rust-probe" in saved
            return
        time.sleep(0.05)
    raise RuntimeError("Rust did not save its confirmed peer before shutdown")


def check_file_lifecycle(binary, directory):
    path = directory / "disabled.yaml"
    original = "config: [unterminated"
    path.write_text(original, encoding="utf-8")
    management, peer = two_ports()
    with start_server(binary, management, peer, enabled=False, state_file=path) as server:
        ready(server, management)
        stop(server)
    assert path.read_text(encoding="utf-8") == original
    assert list(directory.glob("disabled.yaml*")) == [path]

    path = directory / "generated.yaml"
    identities = []
    for _ in range(2):
        management, peer = two_ports()
        with start_server(
            binary, management, peer, enabled=True, node_id=None, state_file=path,
        ) as server:
            ready(server, management)
            saved = path.read_text(encoding="utf-8")
            identity = re.search(r"nodeId: +['\"]?([0-9a-f-]{36})", saved)
            assert identity is not None, "Rust did not persist its generated node identity"
            identities.append(identity.group(1))
            stop(server)
    assert identities[0] == identities[1], "the generated identity changed at restart"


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
        "it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerStateRestartProbe",
    ]
    with TemporaryDirectory() as work:
        check_file_lifecycle(args.binary, Path(work))
    with TemporaryDirectory() as work, process(command, capture=True) as java:
        path = Path(work) / "p2p.yaml"
        path.write_text("config:\n  shareFunctions: true\nstate:\n  nodeId: rust-probe\n", encoding="utf-8")
        event = java_line(java)
        assert event.startswith("READY "), f"unexpected startup event: {event}"
        seed = event.removeprefix("READY ")
        for initial_seed in (seed, None):
            management, peer = two_ports()
            with start_server(
                args.binary, management, peer, enabled=True, seed=initial_seed,
                node_id=None, state_file=path,
            ) as server:
                ready(server, management)
                assert java_line(java, limit=18) == f"ADDED {BIND}:{peer}"
                wait_for_saved_peer(path, seed)
                stop(server)
                assert java_line(java) == f"REMOVED {BIND}:{peer}"
        assert java.wait(timeout=LIMIT) == 0
    print("disabled=untouched generated=stable config=preserved peer=saved restart=joined-from-state")


if __name__ == "__main__":
    main()
