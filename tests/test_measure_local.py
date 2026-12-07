"""Real-process and loopback checks for the local measurement harness."""
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import socket
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("measure_support", ROOT / "scripts/measure_support.py")
measure = importlib.util.module_from_spec(spec)
spec.loader.exec_module(measure)

class MeasurementTest(unittest.TestCase):
    def test_sampler_reads_the_child_not_the_driver(self):
        child = subprocess.Popen([sys.executable, "-u", "-c", "import time; data=bytearray(32*1024*1024); print('ready'); time.sleep(20)"], stdout=subprocess.PIPE, text=True)
        try:
            self.assertEqual(child.stdout.readline().strip(), "ready")
            sample = measure.sample_process(child.pid)
            self.assertGreaterEqual(sample["rssBytes"], 32*1024*1024)
            self.assertGreaterEqual(sample["kernelVmHwmBytes"], sample["rssBytes"])
            self.assertGreaterEqual(sample["cpuSeconds"], 0)
        finally:
            child.terminate()
            child.communicate(timeout=3)

    def test_artifact_hash_and_module_selection_are_verified(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp)/"server"
            binary.write_bytes(b"first build")
            artifact = {"schemaVersion": 1, "requestedModules": [], "effectiveModules": [], "dependencyFeatures": [], "sourceCommit": "a"*40, "lockfileSha256": "b"*64, "target": "x86_64-unknown-linux-gnu", "rustcVersion": "1.100.1", "profile": "release", "tls": "rustls", "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest()}
            manifest = Path(tmp)/"manifest.json"
            manifest.write_text(json.dumps(artifact))
            self.assertEqual(measure.verify_artifact(binary, manifest).get("binarySha256"), artifact["binarySha256"])
            binary.write_bytes(b"different build")
            with self.assertRaisesRegex(ValueError, "hash"):
                measure.verify_artifact(binary, manifest)
            binary.write_bytes(b"first build")
            artifact["effectiveModules"] = ["build-metadata"]
            manifest.write_text(json.dumps(artifact))
            with self.assertRaisesRegex(ValueError, "modules"):
                measure.verify_artifact(binary, manifest)

    def test_load_reports_rejections_and_missed_rate_without_a_queue(self):
        lock = threading.Lock()
        seen = []
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                with lock: seen.append(self.path)
                time.sleep(0.08)
                self.send_response(429)
                self.send_header("Content-Length", "0")
                self.end_headers()
            def log_message(self, *_): pass
        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=upstream.serve_forever, daemon=True)
        thread.start()
        try:
            report = measure.run_load(f"http://127.0.0.1:{upstream.server_port}/invoke", b'{"input":1}', 1, duration=0.4, rate=100, concurrency=2)
            self.assertEqual(report["offered"], 40)
            self.assertGreater(report["sent"], 0)
            self.assertLess(report["sent"], report["offered"])
            self.assertGreater(report["concurrencySkipped"], 0)
            self.assertEqual(report["offered"], report["attempted"] + report["lateArrivals"] + report["concurrencySkipped"])
            self.assertEqual(report["sent"], len(seen))
            self.assertEqual(report["completed"], report["sent"])
            self.assertEqual(report["rejected"], report["completed"])
            self.assertEqual(report["errors"], 0)
            self.assertEqual(report["outstanding"], 0)
            self.assertTrue(report["inconclusiveReasons"])
        finally:
            upstream.shutdown()
            upstream.server_close()
            thread.join(timeout=3)

    def test_late_arrival_is_distinct_from_a_busy_driver(self):
        clock = mock.Mock()
        clock.monotonic.side_effect = [0, 0, 2, 2, 2, 2]
        with mock.patch.object(measure, "time", clock):
            report = measure.run_load("http://127.0.0.1:1/invoke", b"{}", 1,
                                      duration=1, rate=1, concurrency=1)
        self.assertEqual(report["offered"], 1)
        self.assertEqual(report["attempted"], 0)
        self.assertEqual(report["lateArrivals"], 1)
        self.assertEqual(report["concurrencySkipped"], 0)
        self.assertIn("Offered request rate was not sustained", report["inconclusiveReasons"])

    def test_invalid_port_is_rejected_before_starting_the_driver(self):
        with self.assertRaisesRegex(ValueError, "Port"):
            measure.run_load("http://127.0.0.1:invalid/invoke", b"{}", 1,
                             duration=0.1, rate=10, concurrency=1)

    def test_connection_creation_failure_is_counted(self):
        report = measure.run_load("http://bad host.invalid/invoke", b"{}", 1,
                                  duration=0.1, rate=10, concurrency=1)
        self.assertEqual(report["attempted"], 1)
        self.assertEqual(report["errors"], 1)
        self.assertEqual(report["outstanding"], 0)

    def test_transport_failures_are_reported_separately(self):
        # Reserve a port without listening, so no unrelated listener can take it.
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            report = measure.run_load(f"http://127.0.0.1:{reserved.getsockname()[1]}/invoke", b'{}', 1, duration=0.2, rate=10, concurrency=1, timeout=0.2)
        self.assertGreater(report["attempted"], 0)
        self.assertEqual(report["errors"], report["attempted"])
        self.assertEqual(report["sent"], 0)
        self.assertEqual(report["completed"], 0)
        self.assertEqual(report["outstanding"], 0)
        self.assertTrue(report["inconclusiveReasons"])

    def test_success_and_wrong_outputs_are_distinguished(self):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                payload = b'{"status":"success","output":"ok"}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            def log_message(self, *_): pass
        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=upstream.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{upstream.server_port}/invoke"
            good = measure.run_load(url, b'{}', "ok", duration=0.2, rate=10, concurrency=1)
            self.assertGreater(good["completed"], 0)
            self.assertEqual(good["completed"], good["sent"])
            self.assertEqual(good["responseErrors"], 0)
            bad = measure.run_load(url, b'{}', "wrong", duration=0.2, rate=10, concurrency=1)
            self.assertGreater(bad["responseErrors"], 0)
            self.assertEqual(bad["responseErrors"], bad["completed"])
            self.assertEqual(bad["errors"], 0)
            self.assertTrue(bad["inconclusiveReasons"])
        finally:
            upstream.shutdown()
            upstream.server_close()
            thread.join(timeout=3)

if __name__ == "__main__": unittest.main()
