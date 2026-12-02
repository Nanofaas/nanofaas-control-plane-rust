#!/usr/bin/env python3
"""Exercise the private Rust HTTP pool with real local TLS and child-only trust.

Build the library test binary with Cargo --no-run --message-format=json, then:
  python3 scripts/check_http_pool_tls_local.py --test-binary PATH
Certificates are ephemeral. No system trust, routing, firewall or SDK changes.
"""
import argparse
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
import threading
import time

PROBE = "http_pool::tests::tls_probe_from_environment"
MARKER = "POOL_TLS_PROBE_RESULT="


def make_certificates(root):
    (root / "empty-trust").mkdir()

    def openssl(*arguments):
        subprocess.run(["openssl", *arguments], cwd=root, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=15)

    for name in ("ca", "other-ca"):
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-subj", f"/CN=NanoFaaS ephemeral pool {name}", "-keyout", f"{name}.key",
                "-out", f"{name}.pem", "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign")
    openssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
            "-keyout", "server.key", "-out", "server.csr")
    (root / "extensions").write_text(
        "subjectAltName=DNS:localhost\nbasicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n")
    openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
            "-CAcreateserial", "-days", "1", "-extfile", "extensions", "-out", "server.pem")


@contextmanager
def https_fixture(root):
    observations = {"requests": [], "connections": 0}

    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def get_request(self):
            connection, address = super().get_request()
            observations["connections"] += 1
            return connection, address

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            observations["requests"].append(json.loads(body))
            payload = b'{"transport":"TLS"}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            self.wfile.flush()

        def log_message(self, *_):
            pass

    server = Server(("127.0.0.1", 0), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(root / "server.pem", root / "server.key")
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_port, observations
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


@contextmanager
def stalled_tls_fixture():
    """Accept/read ClientHello bytes but never answer; observe actual peer EOF."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    listener.settimeout(.1)
    stop = threading.Event()
    lock = threading.Lock()
    state = {"accepted": 0, "active": 0, "peerEof": 0}
    sockets = set()
    workers = []

    def read_connection(connection):
        try:
            connection.settimeout(.1)
            while not stop.is_set():
                try:
                    if not connection.recv(65536):
                        with lock:
                            state["peerEof"] += 1
                        break
                except socket.timeout:
                    continue
                except OSError:
                    break
        finally:
            connection.close()
            with lock:
                sockets.discard(connection)
                state["active"] -= 1

    def accept_connections():
        while not stop.is_set():
            try:
                connection, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with lock:
                state["accepted"] += 1
                state["active"] += 1
                sockets.add(connection)
            worker = threading.Thread(target=read_connection, args=(connection,), daemon=True)
            workers.append(worker)
            worker.start()

    thread = threading.Thread(target=accept_connections, daemon=True)
    thread.start()

    def snapshot():
        with lock:
            return dict(state)

    try:
        yield listener.getsockname()[1], snapshot
    finally:
        stop.set()
        listener.close()
        thread.join(timeout=3)
        with lock:
            remaining = list(sockets)
        for connection in remaining:
            connection.close()
        for worker in workers:
            worker.join(timeout=3)


def run_probe(binary, root, case, endpoint):
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith("NANOFAAS_") and key.lower() not in
                   ("http_proxy", "https_proxy", "all_proxy", "no_proxy")}
    environment.update({
        "SSL_CERT_FILE": str(root / ("other-ca.pem" if case == "untrusted" else "ca.pem")),
        "SSL_CERT_DIR": str(root / "empty-trust"),
        "NANOFAAS_POOL_TLS_ENDPOINT": endpoint,
        "NANOFAAS_POOL_TLS_CASE": case,
    })
    child = subprocess.run([str(binary), "--ignored", "--exact", PROBE, "--nocapture"],
                           env=environment, capture_output=True, text=True, timeout=25)
    if child.returncode:
        raise AssertionError(f"{case}: probe exited {child.returncode}\n"
                             f"{child.stdout[-10000:]}\n{child.stderr[-10000:]}")
    records = [json.loads(line.split(MARKER, 1)[1])
               for line in child.stdout.splitlines() if MARKER in line]
    if len(records) != 1:
        raise AssertionError(f"{case}: expected one actual probe result; got {records}")
    record = records[0]
    expected = {"trusted": "success", "untrusted": "tls_error", "wrong-host": "tls_error",
                "handshake-timeout": "handshake_timeout", "outer-timeout": "outer_timeout"}[case]
    if (record.get("case"), record.get("outcome"), record.get("requests"),
            record.get("physical_after_close")) != (case, expected, 2 if case == "trusted" else 0, 0):
        raise AssertionError((case, record))
    elapsed = record.get("elapsed_ms")
    if not isinstance(elapsed, (int, float)) or elapsed < 0:
        raise AssertionError((case, "invalid elapsed time", record))
    if case == "handshake-timeout" and not 9000 <= elapsed < 15000:
        raise AssertionError((case, "expected the TLS deadline, not the 1s acquisition deadline", record))
    if case == "outer-timeout" and not 100 <= elapsed < 5000:
        raise AssertionError((case, "expected the 200ms outer deadline", record))
    return record


def verify(binary):
    results = []
    with tempfile.TemporaryDirectory(prefix="nanofaas-pool-tls-") as temporary:
        root = Path(temporary)
        make_certificates(root)
        for case, host in (("trusted", "localhost"), ("untrusted", "localhost"),
                           ("wrong-host", "127.0.0.1")):
            with https_fixture(root) as (port, observed):
                record = run_probe(binary, root, case, f"https://{host}:{port}/")
                if case == "trusted":
                    if observed != {"connections": 1,
                                    "requests": [{"input": {"check": "trusted"}}] * 2}:
                        raise AssertionError((case, "expected two requests on one TLS socket", observed))
                elif observed["requests"]:
                    raise AssertionError((case, "invalid TLS reached application", observed))
                record["upstream"] = dict(observed)
                results.append(record)
        for case in ("handshake-timeout", "outer-timeout"):
            with stalled_tls_fixture() as (port, snapshot):
                record = run_probe(binary, root, case, f"https://localhost:{port}/")
                deadline = time.monotonic() + 2
                while snapshot()["active"] and time.monotonic() < deadline:
                    time.sleep(.01)
                observed = snapshot()
                if observed != {"accepted": 1, "active": 0, "peerEof": 1}:
                    raise AssertionError((case, "stalled TLS socket did not physically drain", observed))
                record["upstream"] = observed
                record["peerObservationScope"] = "after probe child exit; not alone proof of pre-exit drain"
                results.append(record)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test-binary", required=True, type=Path)
    args = parser.parse_args()
    binary = args.test_binary.resolve(strict=True)
    print(json.dumps({
        "scope": "Private cfg(test) pool; actual local TLS, not production dispatch",
        "testBinarySha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "harnessSha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "checks": verify(binary),
    }, indent=2))
