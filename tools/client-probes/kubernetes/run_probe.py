#!/usr/bin/env python3
"""Finite loopback HTTPS proof for kube 5.2.0. Proof-only; no production adoption.

Explicit Config::new in the Rust binary; this script never reads host credentials.
Fake tokens only. All servers/threads are stopped in finally blocks.
"""

import argparse
import json
import os
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from pathlib import Path

PROBE = str(Path(__file__).resolve().parent)
ROOT = str(Path(PROBE).parents[2])
TARGET = str(Path(os.environ.get("CARGO_TARGET_DIR", os.path.join(ROOT, "target", "m4-kube-probe"))).resolve())
BIN = os.path.join(TARGET, "debug", "nanofaas-kube-client-probe")
CARGO = os.environ.get("CARGO", "cargo")
OUTPUT = os.path.join(TARGET, "evidence")


class State:
    def __init__(self, token_path=None):
        self.lock = threading.Lock()
        self.requests = []
        self.tcp_accepts = 0
        self.accepted_token = "token1"
        self.require_auth = True
        self.force_status = None
        self.rotate_on_success = False
        self.write_token2 = False
        self.token_path = token_path
        self.rotated = False
        self.list_calls = 0
        self.watch_calls = 0
        self.watch_eof = False
        self.watch_eof_at = None
        self.watch_held = False
        self.scale_replicas = 1
        self.scale_no_spec = False
        self.handler_threads = set()
        self.connections = set()
        self.active_connections = 0


def slice_json(name, address, rv):
    return {
        "apiVersion": "discovery.k8s.io/v1",
        "kind": "EndpointSlice",
        "metadata": {
            "name": name,
            "namespace": "probe",
            "resourceVersion": str(rv),
            "labels": {"kubernetes.io/service-name": "fn-probe"},
        },
        "addressType": "IPv4",
        "endpoints": [
            {"addresses": [address], "conditions": {"ready": True}}
        ],
    }


def deployment_json(replicas=1):
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {
            "name": "fn-probe",
            "namespace": "probe",
            "resourceVersion": "100",
            "generation": 1,
        },
        "spec": {
            "replicas": replicas,
            "selector": {"matchLabels": {"function": "probe"}},
            "template": {
                "metadata": {"labels": {"function": "probe"}},
                "spec": {
                    "containers": [
                        {"name": "function", "image": "probe:latest"}
                    ]
                },
            },
        },
        "status": {"readyReplicas": replicas, "observedGeneration": 1},
    }


def scale_json(replicas=1, resource_version="123", include_spec=True):
    result = {
        "apiVersion": "autoscaling/v1",
        "kind": "Scale",
        "metadata": {
            "name": "fn-probe",
            "namespace": "probe",
            "resourceVersion": resource_version,
        },
        "status": {"replicas": replicas},
    }
    if include_spec:
        result["spec"] = {"replicas": replicas}
    return result


def status_json(code, reason):
    return {
        "kind": "Status",
        "apiVersion": "v1",
        "status": "Failure",
        "code": code,
        "reason": reason,
        "message": reason,
    }


class FixtureServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, handler, state):
        self.state = state
        super().__init__(addr, handler)

    def get_request(self):
        self.state.tcp_accepts += 1
        return super().get_request()

    def handle_error(self, request, client_address):
        pass


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        state = self.server.state
        with state.lock:
            state.active_connections += 1
            state.handler_threads.add(threading.current_thread())
            state.connections.add(self.connection)

    def finish(self):
        state = self.server.state
        with state.lock:
            state.active_connections -= 1
            state.handler_threads.discard(threading.current_thread())
            state.connections.discard(self.connection)
        super().finish()

    def log_message(self, fmt, *args):
        pass

    def _record(self, body=None):
        parsed = urlparse(self.path)
        record = {
            "method": self.command,
            "path": parsed.path,
            "query": parsed.query,
            "auth": self.headers.get("Authorization", ""),
            "content_type": self.headers.get("Content-Type", ""),
            "body": body,
        }
        with self.server.state.lock:
            self.server.state.requests.append(record)

    def _authorized(self):
        state = self.server.state
        if not state.require_auth:
            return True
        return self.headers.get("Authorization", "") == "Bearer " + state.accepted_token

    def _send_json(self, code, obj):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)
        self.close_connection = True

    def _read_body(self):
        length = int(self.headers.get("Content-Length", "0"))
        return self.rfile.read(length).decode("utf-8", "replace")

    def _maybe_rotate(self):
        state = self.server.state
        if not state.rotate_on_success or state.rotated:
            return
        with state.lock:
            state.rotated = True
            state.accepted_token = "token2"
            if state.write_token2 and state.token_path:
                with open(state.token_path, "w", encoding="utf-8") as handle:
                    handle.write("token2")

    def _reject_or_force(self):
        state = self.server.state
        if state.force_status is not None:
            self._send_json(state.force_status, status_json(state.force_status, "Forced"))
            return True
        if not self._authorized():
            self._send_json(401, status_json(401, "Unauthorized"))
            return True
        return False

    def do_GET(self):
        parsed = urlparse(self.path)
        query = parse_qs(parsed.query)
        if query.get("watch") == ["true"]:
            self._watch()
            return
        self._record()
        if self._reject_or_force():
            return
        if parsed.path.endswith("/endpointslices"):
            self._list()
        elif parsed.path.endswith("/scale"):
            self._send_json(200, scale_json(
                self.server.state.scale_replicas,
                include_spec=not self.server.state.scale_no_spec,
            ))
        elif parsed.path.endswith("/deployments/fn-probe"):
            # Authorized token1 has already been read from this request; rotate the
            # fixture's expected token/file before returning the warmup response.
            self._maybe_rotate()
            self._send_json(200, deployment_json(self.server.state.scale_replicas))
        else:
            self._send_json(404, status_json(404, "NotFound"))

    def do_PATCH(self):
        body = self._read_body()
        self._record(body)
        if self._reject_or_force():
            return
        self._send_json(200, deployment_json())

    def do_PUT(self):
        body = self._read_body()
        self._record(body)
        if self._reject_or_force():
            return
        parsed = urlparse(self.path)
        if parsed.path.endswith("/scale"):
            try:
                replicas = json.loads(body)["spec"]["replicas"]
            except (ValueError, KeyError, TypeError):
                replicas = 3
            self.server.state.scale_replicas = replicas
            self._send_json(200, scale_json(replicas))
        else:
            self._send_json(200, deployment_json())

    def do_POST(self):
        body = self._read_body()
        self._record(body)
        if self._reject_or_force():
            return
        self._send_json(200, deployment_json())

    def _list(self):
        state = self.server.state
        with state.lock:
            call = state.list_calls
            state.list_calls += 1
        query = parse_qs(urlparse(self.path).query)
        if "continue" in query:
            items = [slice_json("slice-c", "10.0.0.3", 10)]
            meta = {"resourceVersion": "10"}
        elif call == 0:
            items = [
                slice_json("slice-a", "10.0.0.1", 10),
                slice_json("slice-b", "10.0.0.2", 10),
            ]
            meta = {"resourceVersion": "10", "continue": "next"}
        else:
            items = [slice_json("slice-a2", "10.0.0.1", 20)]
            meta = {"resourceVersion": "20"}
        self._send_json(
            200,
            {
                "apiVersion": "discovery.k8s.io/v1",
                "kind": "EndpointSliceList",
                "metadata": meta,
                "items": items,
            },
        )

    def _chunk(self, obj):
        data = (json.dumps(obj) + "\n").encode()
        self.wfile.write(f"{len(data):X}\r\n".encode() + data + b"\r\n")
        self.wfile.flush()

    def _watch(self):
        self._record()
        state = self.server.state
        if not self._authorized():
            self._send_json(401, status_json(401, "Unauthorized"))
            return
        with state.lock:
            call = state.watch_calls
            state.watch_calls += 1
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        try:
            if call == 0:
                self._chunk({"type": "ADDED", "object": slice_json("slice-a", "10.0.0.1", 11)})
                self._chunk({"type": "MODIFIED", "object": slice_json("slice-b", "10.0.0.2", 12)})
                self._chunk({"type": "DELETED", "object": slice_json("slice-b", "10.0.0.2", 13)})
                self._chunk({"type": "ERROR", "object": status_json(410, "Expired")})
                self.wfile.write(b"0\r\n\r\n")
                self.wfile.flush()
                self.close_connection = True
            else:
                # Held watch: do not send a terminating chunk or close the server side.
                # Detect the client's TLS/transport EOF while the Rust process is alive.
                self._chunk({"type": "ADDED", "object": slice_json("slice-d", "10.0.0.4", 21)})
                state.watch_held = True
                self.connection.settimeout(0.1)
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    try:
                        data = self.connection.recv(1)
                        if data == b"":
                            state.watch_eof = True
                            state.watch_eof_at = time.monotonic()
                            break
                    except socket.timeout:
                        continue
                    except (ssl.SSLError, OSError):
                        state.watch_eof = True
                        state.watch_eof_at = time.monotonic()
                        break
                self.close_connection = True
        except (BrokenPipeError, ConnectionResetError, OSError):
            if call >= 1:
                state.watch_eof = True
                state.watch_eof_at = time.monotonic()
            self.close_connection = True


def run_openssl(args):
    subprocess.run(["openssl"] + args, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def make_ca(directory, name):
    key = os.path.join(directory, name + "-ca.key")
    pem = os.path.join(directory, name + "-ca.pem")
    run_openssl([
        "req", "-x509", "-newkey", "rsa:2048", "-nodes",
        "-keyout", key, "-out", pem, "-days", "1",
        "-subj", f"/CN={name}",
        "-addext", "basicConstraints=critical,CA:TRUE",
    ])
    der = os.path.join(directory, name + "-ca.der")
    run_openssl(["x509", "-in", pem, "-outform", "DER", "-out", der])
    return key, pem, der


def make_server_cert(directory, prefix, ca_key, ca_pem):
    key = os.path.join(directory, prefix + ".key")
    csr = os.path.join(directory, prefix + ".csr")
    cert = os.path.join(directory, prefix + ".pem")
    ext = os.path.join(directory, prefix + ".ext")
    run_openssl([
        "req", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", csr,
        "-subj", "/CN=localhost",
    ])
    with open(ext, "w", encoding="utf-8") as handle:
        handle.write("subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\n")
    run_openssl([
        "x509", "-req", "-in", csr, "-CA", ca_pem, "-CAkey", ca_key,
        "-CAcreateserial", "-out", cert, "-days", "1", "-extfile", ext,
    ])
    return cert, key


def start_server(state, cert, key):
    httpd = FixtureServer(("127.0.0.1", 0), Handler, state)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certfile=cert, keyfile=key)
    httpd.socket = context.wrap_socket(httpd.socket, server_side=True)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    return httpd, thread, httpd.server_address[1]


def stop_server(httpd, thread):
    state = httpd.state
    try:
        httpd.shutdown()
    finally:
        httpd.server_close()
        thread.join(timeout=2)
        for connection in list(state.connections):
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                connection.close()
            except OSError:
                pass
        for handler_thread in list(state.handler_threads):
            if handler_thread is not threading.current_thread():
                handler_thread.join(timeout=2)
        if state.active_connections != 0 or state.handler_threads:
            raise RuntimeError(
                f"fixture cleanup failed: active={state.active_connections}, "
                f"threads={len(state.handler_threads)}"
            )


def run_rust(case, env_extra, timeout=20):
    env = os.environ.copy()
    env.update(env_extra)
    proc = subprocess.run([BIN, case], env=env, capture_output=True, text=True, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(f"{case}: process exited {proc.returncode}; stderr={proc.stderr[-500:]}")
    lines = [line for line in proc.stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError(f"{case}: no Rust output; stderr={proc.stderr[-500:]}")
    return json.loads(lines[-1]), proc


def wait_until(predicate, timeout, proc=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            return False
        if predicate():
            return True
        time.sleep(0.02)
    return False


def parse_watch_requests(requests):
    lists = []
    watches = []
    for request in requests:
        if request["method"] != "GET" or not request["path"].endswith("/endpointslices"):
            continue
        query = parse_qs(request["query"])
        if query.get("watch") == ["true"]:
            watches.append(query)
        else:
            lists.append(query)
    return lists, watches


def build_probe():
    log_path = os.path.join(OUTPUT, "cargo-build.log")
    env = os.environ.copy()
    env.update({
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    })
    args = [
        "build", "--locked", "--offline",
        "--manifest-path", os.path.join(PROBE, "Cargo.toml"),
        "--target-dir", TARGET,
    ]
    with open(log_path, "w", encoding="utf-8") as log:
        proc = subprocess.run(
            [CARGO] + args, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=600,
        )
    if proc.returncode != 0:
        raise RuntimeError(f"cargo build failed; see {log_path}")
    if not os.path.exists(BIN):
        raise RuntimeError(f"binary missing at {BIN}")


def main():
    global OUTPUT
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", action="store_true")
    parser.add_argument("--output-dir", default=OUTPUT)
    args = parser.parse_args()
    OUTPUT = os.path.abspath(args.output_dir)
    os.makedirs(OUTPUT, exist_ok=True)
    if args.build:
        build_probe()
    results = []
    temp = tempfile.mkdtemp(prefix="m4-kube-probe-")
    try:
        trusted_ca_key, trusted_ca_pem, trusted_ca_der = make_ca(temp, "trusted")
        other_ca_key, other_ca_pem, other_ca_der = make_ca(temp, "other")
        trusted_cert, trusted_key = make_server_cert(temp, "trusted-server", trusted_ca_key, trusted_ca_pem)
        other_cert, other_key = make_server_cert(temp, "other-server", other_ca_key, other_ca_pem)
        token_path = os.path.join(temp, "token")
        with open(token_path, "w", encoding="utf-8") as handle:
            handle.write("token1")
        base_env = {
            "PROBE_CA_DER": trusted_ca_der,
            "PROBE_TOKEN": token_path,
            "PROBE_NAMESPACE": "probe",
            "PROBE_TLS_NAME": "localhost",
        }

        # Case 1a: trusted CA, typed Deployment GET.
        state = State(token_path)
        httpd, thread, port = start_server(state, trusted_cert, trusted_key)
        try:
            result, _ = run_rust("case1-trusted", {**base_env, "PROBE_URL": f"https://127.0.0.1:{port}"})
            requests = list(state.requests)
            ok = result["result"] == "ok" and len(requests) == 1 and requests[0]["method"] == "GET"
            results.append({"case": "trusted-ca", "ok": ok, "rust": result,
                            "requests": [r["method"] + " " + r["path"] for r in requests],
                            "tcp_accepts": state.tcp_accepts})
        finally:
            stop_server(httpd, thread)

        # Case 1b: unrelated CA, zero HTTP requests.
        state = State(token_path)
        httpd, thread, port = start_server(state, other_cert, other_key)
        try:
            result, _ = run_rust("case1-untrusted", {**base_env, "PROBE_URL": f"https://127.0.0.1:{port}"})
            requests = list(state.requests)
            ok = result["result"] == "err" and len(requests) == 0
            results.append({"case": "untrusted-ca", "ok": ok, "rust": result,
                            "requests": [], "tcp_accepts": state.tcp_accepts})
        finally:
            stop_server(httpd, thread)

        # Case 2a: bare client, token1 then token1(401), no retry.
        with open(token_path, "w", encoding="utf-8") as handle:
            handle.write("token1")
        state = State(token_path)
        state.rotate_on_success = True
        state.write_token2 = True
        httpd, thread, port = start_server(state, trusted_cert, trusted_key)
        try:
            result, _ = run_rust("case2-bare", {**base_env, "PROBE_URL": f"https://127.0.0.1:{port}"})
            auths = [r["auth"] for r in state.requests]
            ok = (result["result"] == "err" and auths == ["Bearer token1", "Bearer token1"]
                  and "token2" not in auths)
            results.append({"case": "bare-401-gap", "ok": ok, "rust": result,
                            "auths": auths, "methods": [r["method"] for r in state.requests]})
        finally:
            stop_server(httpd, thread)

        # Case 2b: bounded one-rebuild adapter, token1, token1(401), token2 success.
        with open(token_path, "w", encoding="utf-8") as handle:
            handle.write("token1")
        state = State(token_path)
        state.rotate_on_success = True
        state.write_token2 = True
        httpd, thread, port = start_server(state, trusted_cert, trusted_key)
        try:
            result, _ = run_rust("case2-adapter", {**base_env, "PROBE_URL": f"https://127.0.0.1:{port}"})
            auths = [r["auth"] for r in state.requests]
            ok = (result["result"] == "ok" and auths == ["Bearer token1", "Bearer token1", "Bearer token2"]
                  and result.get("attempts") == 3 and "adapter_attempts=2" in result.get("detail", ""))
            results.append({"case": "adapter-401-rebuild", "ok": ok, "rust": result,
                            "auths": auths, "methods": [r["method"] for r in state.requests]})
        finally:
            stop_server(httpd, thread)

        # Case 2c: rejected/unchanged token caps retry and propagates 401.
        with open(token_path, "w", encoding="utf-8") as handle:
            handle.write("token1")
        state = State(token_path)
        state.rotate_on_success = True
        state.write_token2 = False
        httpd, thread, port = start_server(state, trusted_cert, trusted_key)
        try:
            result, _ = run_rust("case2-adapter", {**base_env, "PROBE_URL": f"https://127.0.0.1:{port}"})
            auths = [r["auth"] for r in state.requests]
            ok = (result["result"] == "err" and auths == ["Bearer token1", "Bearer token1", "Bearer token1"]
                  and result.get("attempts") == 3 and "adapter_attempts=2" in result.get("detail", ""))
            results.append({"case": "adapter-rejected-token", "ok": ok, "rust": result,
                            "auths": auths})
        finally:
            stop_server(httpd, thread)

        # Case 2d: non-401 does not trigger auth retry.
        with open(token_path, "w", encoding="utf-8") as handle:
            handle.write("token1")
        state = State(token_path)
        state.force_status = 403
        httpd, thread, port = start_server(state, trusted_cert, trusted_key)
        try:
            result, _ = run_rust("case2-non401", {**base_env, "PROBE_URL": f"https://127.0.0.1:{port}"})
            ok = result["result"] == "err" and len(state.requests) == 1 and result.get("attempts") == 1
            results.append({"case": "adapter-non401", "ok": ok, "rust": result,
                            "requests": len(state.requests)})
        finally:
            stop_server(httpd, thread)

        # Case 2e: transport error is not replayed by the auth adapter.
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        closed_port = sock.getsockname()[1]
        sock.close()
        result, _ = run_rust("case2-transport", {**base_env, "PROBE_URL": f"https://127.0.0.1:{closed_port}"})
        ok = result["result"] == "err" and result.get("attempts") == 1
        results.append({"case": "adapter-transport", "ok": ok, "rust": result})

        # Case 3a: merge PATCH wire.
        state = State(token_path)
        httpd, thread, port = start_server(state, trusted_cert, trusted_key)
        try:
            result, _ = run_rust("case3-merge", {**base_env, "PROBE_URL": f"https://127.0.0.1:{port}"})
            patch = next((r for r in state.requests if r["method"] == "PATCH"), None)
            body = json.loads(patch["body"]) if patch and patch["body"] else None
            ok = (result["result"] == "ok" and patch is not None
                  and patch["path"] == "/apis/apps/v1/namespaces/probe/deployments/fn-probe"
                  and patch["content_type"] == "application/merge-patch+json"
                  and body == {"metadata": {"labels": {"probe": "merge"}}})
            results.append({"case": "merge-patch", "ok": ok, "rust": result,
                            "request": None if patch is None else {
                                "method": patch["method"], "path": patch["path"],
                                "content_type": patch["content_type"], "body": body}})
        finally:
            stop_server(httpd, thread)

        # Case 3b: Java-equivalent scale: GET scale, clear resourceVersion, PUT /scale, GET deployment.
        state = State(token_path)
        httpd, thread, port = start_server(state, trusted_cert, trusted_key)
        try:
            result, _ = run_rust("case3-scale", {**base_env, "PROBE_URL": f"https://127.0.0.1:{port}"})
            requests = list(state.requests)
            methods = [r["method"] + " " + r["path"] for r in requests]
            put = next((r for r in requests if r["method"] == "PUT" and r["path"].endswith("/scale")), None)
            put_body = json.loads(put["body"]) if put and put["body"] else None
            ok = (result["result"] == "ok"
                  and methods == [
                      "GET /apis/apps/v1/namespaces/probe/deployments/fn-probe/scale",
                      "PUT /apis/apps/v1/namespaces/probe/deployments/fn-probe/scale",
                      "GET /apis/apps/v1/namespaces/probe/deployments/fn-probe",
                  ]
                  and put_body is not None
                  and put_body.get("spec", {}).get("replicas") == 3
                  and put_body.get("metadata", {}).get("resourceVersion") is None
                  and "replicas=3" in result.get("detail", ""))
            results.append({"case": "scale-wire", "ok": ok, "rust": result,
                            "requests": methods, "put_body": put_body})
        finally:
            stop_server(httpd, thread)

        # Case 3c: Scale.spec absent (editOrNewSpec equivalent) must create a spec.
        state = State(token_path)
        state.scale_no_spec = True
        httpd, thread, port = start_server(state, trusted_cert, trusted_key)
        try:
            result, _ = run_rust("case3-scale-no-spec", {**base_env, "PROBE_URL": f"https://127.0.0.1:{port}"})
            requests = list(state.requests)
            methods = [r["method"] + " " + r["path"] for r in requests]
            put = next((r for r in requests if r["method"] == "PUT" and r["path"].endswith("/scale")), None)
            put_body = json.loads(put["body"]) if put and put["body"] else None
            ok = (result["result"] == "ok"
                  and methods == [
                      "GET /apis/apps/v1/namespaces/probe/deployments/fn-probe/scale",
                      "PUT /apis/apps/v1/namespaces/probe/deployments/fn-probe/scale",
                      "GET /apis/apps/v1/namespaces/probe/deployments/fn-probe",
                  ]
                  and put_body is not None
                  and put_body.get("spec", {}).get("replicas") == 3
                  and put_body.get("metadata", {}).get("resourceVersion") is None
                  and "replicas=3" in result.get("detail", ""))
            results.append({"case": "scale-no-spec", "ok": ok, "rust": result,
                            "requests": methods, "put_body": put_body})
        finally:
            stop_server(httpd, thread)

        # Case 4: deterministic cancellation while the Rust process is alive, plus a
        # deliberate std::mem::forget leak negative control. The fixture holds the
        # second watch open and detects client TLS/transport EOF via recv, not a write.
        marker = os.path.join(temp, "watch-marker")
        ack = os.path.join(temp, "watch-ack")
        for path in (marker, ack):
            if os.path.exists(path):
                os.remove(path)
        state = State(token_path)
        httpd, thread, port = start_server(state, trusted_cert, trusted_key)
        proc = None
        try:
            env = {
                **base_env,
                "PROBE_URL": f"https://127.0.0.1:{port}",
                "PROBE_DROP_MARKER": marker,
                "PROBE_ACK": ack,
            }
            proc = subprocess.Popen(
                [BIN, "case4-watch"], env={**os.environ, **env},
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            marker_seen = wait_until(lambda: os.path.exists(marker), 5, proc)
            marker_text = ""
            if marker_seen:
                with open(marker, "r", encoding="utf-8") as handle:
                    marker_text = handle.read().strip()
            before = len(state.requests)
            eof_seen = wait_until(lambda: state.watch_eof, 3, proc)
            time.sleep(0.3)
            after = len(state.requests)
            alive_at_observe = proc.poll() is None
            stable = before == after
            ack_written = False
            if marker_seen and eof_seen and stable and alive_at_observe:
                with open(ack, "w", encoding="utf-8") as handle:
                    handle.write("ack")
                ack_written = True
            try:
                stdout, stderr = proc.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                stdout, stderr = proc.communicate(timeout=5)
            lines = [line for line in stdout.splitlines() if line.strip()]
            result = json.loads(lines[-1]) if lines else {
                "result": "err", "detail": f"no output; stderr={stderr[-300:]}", "attempts": 0,
            }
            lists, watches = parse_watch_requests(state.requests)
            selector_ok = all(
                query.get("labelSelector") == ["kubernetes.io/service-name"]
                for query in lists + watches
            )
            page_ok = (
                len(lists) >= 3
                and lists[0].get("limit") == ["2"]
                and "continue" not in lists[0]
                and lists[1].get("continue") == ["next"]
                and "continue" not in lists[2]
            )
            rv_ok = (
                len(watches) >= 2
                and watches[0].get("resourceVersion") == ["10"]
                and watches[1].get("resourceVersion") == ["20"]
            )
            detail = result.get("detail", "")
            phases_ok = (
                result.get("result") == "ok"
                and detail.startswith(
                    "Init,InitApply(slice-a),InitApply(slice-b),InitApply(slice-c),InitDone,"
                    "Apply(slice-a),Apply(slice-b),Delete(slice-b),Err("
                )
                and ",Init,InitApply(slice-a2),InitDone,Apply(slice-d)" in detail
            )
            ok = (
                marker_text == "dropped" and eof_seen and stable and alive_at_observe
                and ack_written and phases_ok and state.watch_held
                and state.watch_calls == 2 and selector_ok and page_ok and rv_ok
            )
            results.append({
                "case": "watch-410-cancel",
                "ok": ok,
                "rust": result,
                "marker": marker_text,
                "watch_eof_while_alive": eof_seen,
                "alive_at_observe": alive_at_observe,
                "stable_requests": stable,
                "ack_written": ack_written,
                "watch_calls": state.watch_calls,
                "list_calls": state.list_calls,
                "watch_held": state.watch_held,
                "selector_ok": selector_ok,
                "page_ok": page_ok,
                "rv_ok": rv_ok,
                "list_queries": [
                    {key: query.get(key) for key in ("limit", "continue", "labelSelector", "resourceVersion")}
                    for query in lists
                ],
                "watch_queries": [
                    {key: query.get(key) for key in ("resourceVersion", "labelSelector", "allowWatchBookmarks")}
                    for query in watches
                ],
                "requests_before_after": [before, after],
            })
        finally:
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
            stop_server(httpd, thread)

        # Negative control: same fixture, but Rust intentionally retains the watch.
        leak_marker = os.path.join(temp, "leak-marker")
        leak_ack = os.path.join(temp, "leak-ack")
        for path in (leak_marker, leak_ack):
            if os.path.exists(path):
                os.remove(path)
        state = State(token_path)
        httpd, thread, port = start_server(state, trusted_cert, trusted_key)
        proc = None
        try:
            env = {
                **base_env,
                "PROBE_URL": f"https://127.0.0.1:{port}",
                "PROBE_DROP_MARKER": leak_marker,
                "PROBE_ACK": leak_ack,
                "PROBE_LEAK_WATCH": "1",
            }
            proc = subprocess.Popen(
                [BIN, "case4-watch"], env={**os.environ, **env},
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            marker_seen = wait_until(lambda: os.path.exists(leak_marker), 5, proc)
            marker_text = ""
            if marker_seen:
                with open(leak_marker, "r", encoding="utf-8") as handle:
                    marker_text = handle.read().strip()
            before = len(state.requests)
            eof_seen = wait_until(lambda: state.watch_eof, 2, proc)
            time.sleep(0.3)
            after = len(state.requests)
            alive_at_observe = proc.poll() is None
            results.append({
                "case": "watch-leak-negative",
                "ok": (
                    marker_seen and marker_text == "leaked"
                    and not eof_seen and alive_at_observe and before == after
                ),
                "marker": marker_text,
                "watch_eof_while_alive": eof_seen,
                "alive_at_observe": alive_at_observe,
                "requests_before_after": [before, after],
                "watch_held": state.watch_held,
            })
        finally:
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
            stop_server(httpd, thread)
    finally:
        shutil.rmtree(temp, ignore_errors=True)

    with open(os.path.join(OUTPUT, "results.json"), "w", encoding="utf-8") as handle:
        json.dump(results, handle, indent=2)
    for entry in results:
        print(json.dumps({k: entry[k] for k in ("case", "ok") if k in entry}))
    if not all(entry["ok"] for entry in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
