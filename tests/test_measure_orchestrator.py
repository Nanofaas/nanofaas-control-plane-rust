"""Focused tests for the local measurement orchestrator.

These use a fixture loopback server in a temporary directory rather than the
Rust binary. The real Rust smoke run is an independent acceptance step; this
file verifies artifact/output refusal, child cleanup, exact short-run settings,
real gauge parsing and drain reporting.
"""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
SPEC = importlib.util.spec_from_file_location("measure_local", SCRIPTS / "measure_local.py")
measure_local = importlib.util.module_from_spec(SPEC)
sys.modules["measure_local"] = measure_local
SPEC.loader.exec_module(measure_local)

GAUGES = {
    "execution_store_size": 0,
    "execution_in_flight_records": 0,
    "invocation_execution_reservations": 0,
    "invocation_canonical_input_bytes": 0,
    "execution_waiters_retained": 0,
}

FIXTURE = r'''#!/usr/bin/env python3
import json
import os
import sys
import threading
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

PID_FILE = __PID_FILE__
TTL_MS = __TTL_MS__
GAUGES = __GAUGES__

args = sys.argv[1:]


def option(name, default=None):
    if name in args:
        index = args.index(name)
        return args[index + 1] if index + 1 < len(args) else default
    for value in args:
        if value.startswith(name + "="):
            return value.split("=", 1)[1]
    return default


if "--dump-config" in args:
    print(json.dumps({
        "api_listen": option("--listen", "127.0.0.1:8080"),
        "management_listen": option("--management-listen", "127.0.0.1:8081"),
        "experimental_in_memory": True,
        "metrics_profile": "soak",
        "sync_outcome_ttl_ms": TTL_MS,
        "shutdown_drain_ms": 100,
    }))
    sys.exit(0)

with open(PID_FILE, "w") as handle:
    handle.write(str(os.getpid()))

api_port = int(option("--listen").rsplit(":", 1)[1])
management_port = int(option("--management-listen").rsplit(":", 1)[1])
functions = {}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send_json(self, status, value):
        body = json.dumps(value, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.startswith("/actuator/health"):
            self.send_json(200, {"status": "UP"})
        elif self.path == "/actuator/prometheus":
            body = "\n".join(
                "# HELP %s g\n# TYPE %s gauge\n%s %s" % (name, name, name, value)
                for name, value in GAUGES.items()
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0") or 0)
        raw = self.rfile.read(length)
        if self.path == "/v1/functions":
            spec = json.loads(raw)
            functions[spec["name"]] = spec
            self.send_json(201, {
                "name": spec["name"],
                "image": spec.get("image", ""),
                "command": [],
                "env": {},
                "timeoutMs": spec.get("timeoutMs", 30000),
                "concurrency": spec.get("concurrency", 4),
                "queueSize": spec.get("queueSize", 100),
                "maxRetries": spec.get("maxRetries", 0),
                "endpointUrl": spec.get("endpointUrl"),
                "requestedExecutionMode": "EXTERNAL",
                "effectiveExecutionMode": "EXTERNAL",
            })
            return
        if self.path.endswith(":invoke"):
            name = self.path[len("/v1/functions/"):-len(":invoke")]
            spec = functions.get(name)
            if spec is None:
                self.send_json(404, {"error": "NOT_FOUND"})
                return
            ingress = json.loads(raw)
            endpoint = urlsplit(spec["endpointUrl"])
            connection = http.client.HTTPConnection(
                endpoint.hostname, endpoint.port, timeout=5
            )
            body = json.dumps(
                {"input": ingress["input"]}, separators=(",", ":")
            ).encode()
            connection.request(
                "POST",
                endpoint.path or "/",
                body=body,
                headers={"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            output = json.loads(response.read())
            connection.close()
            self.send_json(200, {
                "executionId": "fixture",
                "status": "success",
                "output": output,
                "error": None,
                "statusCode": 200,
                "headers": None,
                "encoding": None,
            })
            return
        self.send_response(404)
        self.end_headers()


servers = [
    ThreadingHTTPServer(("127.0.0.1", api_port), Handler),
    ThreadingHTTPServer(("127.0.0.1", management_port), Handler),
]
for server in servers:
    server.daemon_threads = True
threads = [
    threading.Thread(target=server.serve_forever, daemon=True)
    for server in servers
]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
'''

FAIL_FIXTURE = r'''#!/usr/bin/env python3
import json
import sys

args = sys.argv[1:]


def option(name, default=None):
    if name in args:
        index = args.index(name)
        return args[index + 1] if index + 1 < len(args) else default
    for value in args:
        if value.startswith(name + "="):
            return value.split("=", 1)[1]
    return default


if "--dump-config" in args:
    print(json.dumps({
        "api_listen": option("--listen"),
        "management_listen": option("--management-listen"),
        "experimental_in_memory": True,
        "metrics_profile": "soak",
        "sync_outcome_ttl_ms": 30000,
        "shutdown_drain_ms": 100,
    }))
    sys.exit(0)
sys.exit(3)
'''


def write_manifest(directory, binary, modules=()):
    artifact = {
        "schemaVersion": 1,
        "requestedModules": list(modules),
        "effectiveModules": list(modules),
        "dependencyFeatures": [],
        "sourceCommit": "a" * 40,
        "lockfileSha256": "b" * 64,
        "target": "x86_64-unknown-linux-gnu",
        "rustcVersion": "1.100.1",
        "profile": "release",
        "tls": "rustls",
        "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
    }
    path = Path(directory) / "artifact-manifest.json"
    path.write_text(json.dumps(artifact))
    return path


def write_fixture(directory, script=FIXTURE, pid_file=None, gauges=None, ttl_ms=30000):
    text = script
    text = text.replace("__PID_FILE__", repr(str(pid_file)))
    text = text.replace("__TTL_MS__", str(ttl_ms))
    text = text.replace("__GAUGES__", repr(gauges or GAUGES))
    path = Path(directory) / "fixture-server"
    path.write_text(text)
    path.chmod(0o755)
    return path


def read_report(directory):
    return json.loads((Path(directory) / "report.json").read_text())


def pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


class DrainServer:
    def __init__(self, body):
        self.body = body
        self.server = None
        self.thread = None

    def __enter__(self):
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                payload = outer.body.encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self.server.server_port

    def __exit__(self, *_):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)


class StillRunning:
    returncode = None

    def poll(self):
        return None


class MeasurementOrchestratorTest(unittest.TestCase):
    def test_invalid_artifact_is_rejected_before_any_process_or_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "server"
            binary.write_bytes(b"not the built artifact")
            artifact = {
                "schemaVersion": 1,
                "requestedModules": [],
                "effectiveModules": [],
                "dependencyFeatures": [],
                "sourceCommit": "a" * 40,
                "lockfileSha256": "b" * 64,
                "target": "x86_64-unknown-linux-gnu",
                "rustcVersion": "1.100.1",
                "profile": "release",
                "tls": "rustls",
                "binarySha256": "0" * 64,
            }
            manifest = Path(tmp) / "artifact-manifest.json"
            manifest.write_text(json.dumps(artifact))
            output = Path(tmp) / "out"
            with mock.patch.object(measure_local.subprocess, "Popen") as popen:
                code = measure_local.main(
                    ["--binary", str(binary), "--manifest", str(manifest), "--output", str(output)]
                )
            self.assertEqual(code, 2)
            popen.assert_not_called()
            self.assertFalse(output.exists())

    def test_non_core_module_profile_is_rejected_before_spawn(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "server"
            binary.write_bytes(b"core artifact bytes")
            manifest = write_manifest(tmp, binary, modules=("queue",))
            output = Path(tmp) / "out"
            with mock.patch.object(measure_local.subprocess, "Popen") as popen:
                code = measure_local.main(
                    ["--binary", str(binary), "--manifest", str(manifest), "--output", str(output)]
                )
            self.assertEqual(code, 2)
            popen.assert_not_called()
            self.assertFalse(output.exists())

    def test_preexisting_nonempty_output_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "server"
            binary.write_bytes(b"artifact bytes")
            manifest = write_manifest(tmp, binary)
            output = Path(tmp) / "out"
            output.mkdir()
            sentinel = output / "keep.txt"
            sentinel.write_text("do not overwrite")
            with mock.patch.object(measure_local.subprocess, "Popen") as popen:
                code = measure_local.main(
                    ["--binary", str(binary), "--manifest", str(manifest), "--output", str(output)]
                )
            self.assertEqual(code, 2)
            popen.assert_not_called()
            self.assertEqual(sentinel.read_text(), "do not overwrite")

    def test_child_exit_before_readiness_writes_failed_report_and_cleans_up(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = write_fixture(tmp, script=FAIL_FIXTURE, pid_file=Path(tmp) / "pid")
            manifest = write_manifest(tmp, binary)
            output = Path(tmp) / "out"
            code = measure_local.main(
                [
                    "--binary", str(binary),
                    "--manifest", str(manifest),
                    "--output", str(output),
                    "--smoke",
                    "--ready-timeout-seconds", "1",
                ]
            )
            self.assertEqual(code, 1)
            report = read_report(output)
            self.assertEqual(report["status"], "failed")
            self.assertIn("exited before readiness", report["failureReason"])
            self.assertEqual(report["protocol"]["nominal"], False)

    def test_sigint_terminates_owned_child_and_writes_partial_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            pid_file = Path(tmp) / "server.pid"
            binary = write_fixture(tmp, pid_file=pid_file)
            manifest = write_manifest(tmp, binary)
            output = Path(tmp) / "out"
            process = subprocess.Popen(
                [
                    sys.executable,
                    str(SCRIPTS / "measure_local.py"),
                    "--binary", str(binary),
                    "--manifest", str(manifest),
                    "--output", str(output),
                    "--smoke",
                    "--idle-seconds", "30",
                    "--cycles", "0",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                deadline = time.monotonic() + 10
                while not pid_file.exists() and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertTrue(pid_file.exists(), "fixture server never started")
                time.sleep(0.2)
                process.send_signal(signal.SIGINT)
                process.communicate(timeout=10)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.communicate(timeout=5)
            self.assertNotEqual(process.returncode, 0)
            report = read_report(output)
            self.assertEqual(report["status"], "failed")
            self.assertIn("SIGINT", report["failureReason"])
            server_pid = int(pid_file.read_text())
            deadline = time.monotonic() + 5
            while pid_alive(server_pid) and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertFalse(pid_alive(server_pid), "owned server child survived SIGINT cleanup")

    def test_smoke_run_records_exact_short_settings_and_real_drain(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = write_fixture(tmp, pid_file=Path(tmp) / "pid")
            manifest = write_manifest(tmp, binary)
            output = Path(tmp) / "out"
            code = measure_local.main(
                [
                    "--binary", str(binary),
                    "--manifest", str(manifest),
                    "--output", str(output),
                    "--smoke",
                ]
            )
            self.assertEqual(code, 0)
            report = read_report(output)
            self.assertEqual(report["status"], "completed")
            self.assertTrue(report["conclusive"], report["inconclusiveReasons"])
            protocol = report["protocol"]
            self.assertFalse(protocol["nominal"])
            self.assertTrue(protocol["shortened"])
            effective = protocol["effective"]
            self.assertEqual(effective["trials"], 1)
            self.assertEqual(effective["idleSeconds"], 1.0)
            self.assertEqual(effective["loadSeconds"], 2.0)
            self.assertEqual(effective["rate"], 10.0)
            self.assertEqual(effective["concurrency"], 2)
            self.assertEqual(effective["cycles"], 1)
            self.assertEqual(effective["cycleSeconds"], 2.0)
            self.assertEqual(effective["upstreamDelayMs"], 5.0)

            workload = report["workload"]
            self.assertEqual(workload["inputJsonBytes"], 1024)
            self.assertEqual(workload["expectedOutputJsonBytes"], 1024)
            self.assertEqual(workload["invocationEnvelopeBytes"], 1034)
            self.assertGreater(workload["responseEnvelopeBytes"], 0)
            self.assertNotEqual(workload["driverPid"], workload["serverPid"])
            self.assertNotEqual(workload["upstreamPid"], workload["serverPid"])

            self.assertEqual(len(report["trials"]), 1)
            trial = report["trials"][0]
            load = trial["load"]
            self.assertEqual(load["offered"], 20)
            self.assertEqual(load["sent"], load["offered"])
            self.assertEqual(load["completed"], load["offered"])
            self.assertEqual(load["errors"], 0)
            self.assertEqual(load["responseErrors"], 0)
            self.assertEqual(load["rejected"], 0)
            self.assertTrue(trial["drain"]["reachedZero"])
            self.assertEqual(trial["drain"]["violations"], [])
            self.assertTrue(all(value == 0 for value in trial["drain"]["gaugeValues"].values()))
            server_summary = trial["processes"]["processes"]["server"]
            self.assertTrue(server_summary["available"])
            self.assertGreater(server_summary["rssPeakBytes"], 0)
            self.assertGreaterEqual(
                server_summary["kernelHwmPeakBytes"], server_summary["rssPeakBytes"]
            )
            self.assertGreaterEqual(server_summary["cpuSeconds"], 0)

            self.assertEqual(len(report["cycles"]), 1)
            self.assertTrue(report["cycles"][0]["drain"]["reachedZero"])
            self.assertGreaterEqual(report["upstream"]["requests"], 41)
            self.assertEqual(report["upstream"]["invalidRequests"], 0)

            self.assertIsNone(report["imageBytes"])
            self.assertTrue(report["imageBytesReason"])
            self.assertEqual(report["artifact"]["requestedModules"], [])
            self.assertEqual(report["artifact"]["effectiveModules"], [])
            self.assertTrue(report["sharedLibraries"]["libraries"])
            self.assertGreater(report["sharedLibraries"]["totalUniqueBytes"], 0)
            self.assertNotIn(
                report["binary"]["path"],
                [library["path"] for library in report["sharedLibraries"]["libraries"]],
            )
            self.assertIsNotNone(report["host"]["os"]["system"])
            self.assertIsNotNone(report["median"])

            raw_samples = output / report["rawSamples"]["path"]
            raw_loads = output / report["rawLoadResults"]["path"]
            self.assertEqual(
                hashlib.sha256(raw_samples.read_bytes()).hexdigest(),
                report["rawSamples"]["sha256"],
            )
            self.assertEqual(
                hashlib.sha256(raw_loads.read_bytes()).hexdigest(),
                report["rawLoadResults"]["sha256"],
            )
            self.assertTrue((output / "artifact-manifest.json").exists())
            self.assertTrue((output / "config-dump.json").exists())

    def test_sync_outcome_ttl_adapter_accepts_historical_and_precise_shapes(self):
        self.assertEqual(
            measure_local.effective_sync_outcome_ttl_ms({"sync_outcome_ttl_ms": 30000}),
            30000.0,
        )
        self.assertEqual(
            measure_local.effective_sync_outcome_ttl_ms(
                {"sync_outcome_ttl": {"secs": 30, "nanos": 0}}
            ),
            30000.0,
        )
        self.assertEqual(
            measure_local.effective_sync_outcome_ttl_ms(
                {"sync_outcome_ttl": {"secs": 0, "nanos": 500000}}
            ),
            0.5,
        )
        self.assertEqual(
            measure_local.effective_sync_outcome_ttl_ms(
                {"sync_outcome_ttl": {"secs": 1, "nanos": 1}}
            ),
            1000.000001,
        )
        for invalid in [
            {},
            {"sync_outcome_ttl": None},
            {"sync_outcome_ttl": {"secs": 1}},
            {"sync_outcome_ttl": {"secs": -1, "nanos": 0}},
            {"sync_outcome_ttl": {"secs": 0, "nanos": 0}},
            {"sync_outcome_ttl": {"secs": 1, "nanos": 1_000_000_000}},
            {"sync_outcome_ttl": {"secs": "1", "nanos": 0}},
            {"sync_outcome_ttl": {"secs": 1, "nanos": True}},
            # A malformed precise value does not silently fall back to the
            # historical field.
            {"sync_outcome_ttl": "bad", "sync_outcome_ttl_ms": 30000},
            {"sync_outcome_ttl_ms": 0},
            {"sync_outcome_ttl_ms": -1},
            {"sync_outcome_ttl_ms": "30000"},
            {"sync_outcome_ttl_ms": True},
        ]:
            self.assertIsNone(
                measure_local.effective_sync_outcome_ttl_ms(invalid), invalid
            )

    def test_nonzero_and_malformed_gauges_are_inconclusive_not_zero(self):
        body = (
            "execution_store_size 1\n"
            "execution_in_flight_records 0\n"
            "invocation_execution_reservations 0\n"
            "invocation_canonical_input_bytes 0\n"
            "execution_waiters_retained 0\n"
        )
        with DrainServer(body) as port:
            result = measure_local.wait_for_drain(
                port, StillRunning(), ttl_ms=50, grace_seconds=0.2
            )
        self.assertFalse(result["reachedZero"])
        self.assertTrue(any("execution_store_size" in value for value in result["violations"]))
        self.assertEqual(result["gaugeValues"]["execution_store_size"], 1.0)

        malformed = (
            "execution_store_size not-a-number\n"
            "execution_in_flight_records 0\n"
            "invocation_execution_reservations 0\n"
            "invocation_canonical_input_bytes 0\n"
            "execution_waiters_retained 0\n"
        )
        with DrainServer(malformed) as port:
            result = measure_local.wait_for_drain(
                port, StillRunning(), ttl_ms=50, grace_seconds=0.2
            )
        self.assertFalse(result["reachedZero"])
        self.assertIsNone(result["gaugeValues"]["execution_store_size"])
        self.assertTrue(any("malformed" in value for value in result["violations"]))


if __name__ == "__main__":
    unittest.main()
