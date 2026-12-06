"""Check the real Rust membership preview with an unchanged Java seed."""

import argparse
from contextlib import contextmanager
import os
import selectors
import socket
import subprocess
import time
from urllib import request


BIND = "127.0.0.1"
LIMIT = 8


def two_ports():
    with socket.socket() as management, socket.socket() as peer:
        management.bind((BIND, 0))
        peer.bind((BIND, 0))
        return management.getsockname()[1], peer.getsockname()[1]


def reachable(port):
    try:
        with socket.create_connection((BIND, port), timeout=0.25):
            return True
    except ConnectionRefusedError:
        return False


@contextmanager
def process(command, *, capture=False, env=None):
    stdout = subprocess.PIPE if capture else subprocess.DEVNULL
    child = subprocess.Popen(command, stdout=stdout, text=True, env=env)
    try:
        yield child
    finally:
        if child.poll() is None:
            child.kill()
        child.wait()
        if child.stdout is not None:
            child.stdout.close()


def start_server(binary, management, peer, *, enabled, seed=None, node_id="rust-probe", state_file=None):
    command = [
        binary,
        "--experimental-in-memory",
        f"--listen={BIND}:0",
        f"--management-listen={BIND}:{management}",
        f"--nanofaas.p2p.enabled={str(enabled).lower()}",
        f"--nanofaas.p2p.port={peer}",
        f"--nanofaas.p2p.external-host={BIND}",
    ]
    if node_id is not None:
        command.append(f"--nanofaas.p2p.node-id={node_id}")
    if state_file is not None:
        command.append(f"--nanofaas.p2p.state-file={state_file}")
    if seed is not None:
        command.append(f"--nanofaas.p2p.seeds={seed}")
    env = {key: value for key, value in os.environ.items() if not key.startswith("NANOFAAS_")}
    return process(command, env=env)


def ready(server, port):
    url = f"http://{BIND}:{port}/actuator/health"
    opener = request.build_opener(request.ProxyHandler({}))
    deadline = time.monotonic() + LIMIT
    while time.monotonic() < deadline:
        if server.poll() is not None:
            raise RuntimeError(f"control plane exited during startup: {server.returncode}")
        try:
            with opener.open(url, timeout=0.25) as health:
                if health.status == 200:
                    return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("control plane did not report health")


def java_line(java, limit=LIMIT):
    with selectors.DefaultSelector() as selector:
        selector.register(java.stdout, selectors.EVENT_READ)
        if not selector.select(limit):
            raise RuntimeError("Java did not emit the expected membership event")
    return java.stdout.readline().strip()


def stop(server):
    server.terminate()
    assert server.wait(timeout=LIMIT) == 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("classpath")
    args = parser.parse_args()

    management, peer = two_ports()
    with start_server(args.binary, management, peer, enabled=False) as server:
        ready(server, management)
        assert not reachable(peer), "disabled membership opened a socket"
        stop(server)

    management, peer = two_ports()
    check_enabled(args.binary, args.classpath, management, peer)
    management, _ = two_ports()
    check_enabled(args.binary, args.classpath, management, 0)
    print("disabled=closed fixed=joined-java ephemeral=joined-java shutdown=announced socket=released")


def check_enabled(binary, classpath, management, peer):
    java_command = [
        "java",
        "-Dreactor.netty.ioWorkerCount=2",
        "-Dio.netty.transport.noNative=true",
        "-cp",
        classpath,
        "it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerRustJoinProbe",
        f"{BIND}:{peer}" if peer else "",
        BIND,
    ]
    with process(java_command, capture=True) as java:
        event = java_line(java)
        assert event.startswith("READY "), f"unexpected Java startup event: {event}"
        seed = event.removeprefix("READY ")
        with start_server(binary, management, peer, enabled=True, seed=seed) as server:
            ready(server, management)
            added = java_line(java)
            assert added.startswith(f"ADDED {BIND}:"), f"unexpected Java result: {added}"
            address = added.removeprefix("ADDED ")
            actual_port = int(address.rsplit(":", 1)[1])
            assert actual_port > 0 and (peer == 0 or actual_port == peer)
            assert reachable(actual_port), "enabled membership did not open its socket"
            stop(server)
            assert java_line(java) == f"REMOVED {address}"
        assert java.wait(timeout=LIMIT) == 0
    assert not reachable(actual_port), "stopped membership held its socket"


if __name__ == "__main__":
    main()
