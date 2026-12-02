#!/usr/bin/env python3
"""Local footprint measurement orchestrator for the NanoFaaS Rust core binary.

This harness starts only the supplied binary (never Cargo), a fake loopback
upstream in its own process, and a fixed-rate driver in this process. It
verifies the artifact before starting anything, records the effective server
configuration, samples per-PID `/proc` values and soak gauges every 100 ms,
and writes a report with raw evidence. A shortened/smoke run never claims the
nominal protocol.

Usage:
    python3 scripts/measure_local.py --binary PATH --manifest PATH --output DIR
        [--trials N] [--idle-seconds S] [--load-seconds S] [--rate R]
        [--concurrency N] [--cycles N] [--cycle-seconds S]
        [--drain-grace-seconds S] [--ready-timeout-seconds S] [--smoke]
"""
from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import math
import multiprocessing
import os
import platform
import socket
import statistics
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import measure_support  # noqa: E402  (sibling helper, trusted repository code)

GAUGES = (
    "execution_store_size",
    "execution_in_flight_records",
    "invocation_execution_reservations",
    "invocation_canonical_input_bytes",
    "execution_waiters_retained",
)

# The exploratory protocol: three fresh trials and five load/drain cycles.
# Cycle duration is a harness default; the protocol fixes the cycle count and
# the TTL-bounded drain, not the per-cycle load length.
NOMINAL = {
    "trials": 3,
    "idleSeconds": 60.0,
    "loadSeconds": 600.0,
    "rate": 100.0,
    "concurrency": 16,
    "cycles": 5,
    "cycleSeconds": 60.0,
    "drainGraceSeconds": 10.0,
    "readyTimeoutSeconds": 10.0,
    "upstreamDelayMs": 5.0,
}
SMOKE = {
    "trials": 1,
    "idleSeconds": 1.0,
    "loadSeconds": 2.0,
    "rate": 10.0,
    "concurrency": 2,
    "cycles": 1,
    "cycleSeconds": 2.0,
    "drainGraceSeconds": 1.0,
    "readyTimeoutSeconds": 5.0,
    "upstreamDelayMs": 5.0,
}
FUNCTION_NAME = "footprint-core"
SAMPLE_INTERVAL_SECONDS = 0.1
MAX_SAMPLES = 200_000


class UsageError(Exception):
    """Invalid invocation or artifact; nothing has been started."""


def build_payloads():
    """Build exact 1 KiB JSON input/output plus the invocation envelope."""
    input_object = {"data": "a" * 1013}
    output_object = {"result": "b" * 1011}
    input_json = json.dumps(input_object, separators=(",", ":")).encode()
    output_json = json.dumps(output_object, separators=(",", ":")).encode()
    envelope = json.dumps({"input": input_object}, separators=(",", ":")).encode()
    if len(input_json) != 1024 or len(output_json) != 1024:
        raise AssertionError("benchmark payload construction did not produce 1 KiB")
    return input_object, output_object, input_json, output_json, envelope


def resolve_settings(arguments):
    base = dict(SMOKE if arguments.smoke else NOMINAL)
    for flag, key in (
        ("trials", "trials"),
        ("idle_seconds", "idleSeconds"),
        ("load_seconds", "loadSeconds"),
        ("rate", "rate"),
        ("concurrency", "concurrency"),
        ("cycles", "cycles"),
        ("cycle_seconds", "cycleSeconds"),
        ("drain_grace_seconds", "drainGraceSeconds"),
        ("ready_timeout_seconds", "readyTimeoutSeconds"),
    ):
        value = getattr(arguments, flag)
        if value is not None:
            base[key] = value
    if type(base["trials"]) is not int or base["trials"] < 1:
        raise UsageError("--trials must be a positive integer")
    if type(base["cycles"]) is not int or base["cycles"] < 0:
        raise UsageError("--cycles must be a non-negative integer")
    if type(base["concurrency"]) is not int or base["concurrency"] < 1:
        raise UsageError("--concurrency must be a positive integer")
    for key in ("idleSeconds", "loadSeconds", "rate", "cycleSeconds"):
        value = base[key]
        if not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
            raise UsageError(f"{key} must be a positive finite value")
    for key in ("drainGraceSeconds", "readyTimeoutSeconds"):
        value = base[key]
        if not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
            raise UsageError(f"{key} must be a non-negative finite value")
    nominal = (not arguments.smoke) and all(base[key] == NOMINAL[key] for key in NOMINAL)
    return base, nominal


def prepare_output(path):
    output = Path(path)
    if output.exists():
        if not output.is_dir():
            raise UsageError(f"output path is not a directory: {output}")
        if any(output.iterdir()):
            raise UsageError(f"output directory is not empty: {output}")
    else:
        output.mkdir(parents=True)
    return output


def reserve_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as reserved:
        reserved.bind(("127.0.0.1", 0))
        return reserved.getsockname()[1]


def reserve_two_ports():
    first = reserve_port()
    second = reserve_port()
    while second == first:
        second = reserve_port()
    return first, second


def host_identity():
    mount = Path("/sys/fs/cgroup")
    membership_reason = None
    try:
        membership = next(
            line.split(":", 2)[2] for line in Path("/proc/self/cgroup").read_text().splitlines()
            if line.startswith("0::")
        )
        if ".." in Path(membership).parts:
            raise ValueError("membership is outside the visible cgroup namespace")
        cgroup_root = mount / membership.lstrip("/")
    except (OSError, ValueError, StopIteration) as error:
        membership_reason = f"current cgroup v2 membership unavailable: {error}"
        cgroup_root = Path("/nonexistent-nanofaas-cgroup")
    cgroup = {
        "membershipReason": membership_reason,
        "limitsScope": "current process cgroup; readable ancestor limits are recorded separately",
        "path": str(cgroup_root),
        "memoryMaxBytes": None,
        "memoryMaxRaw": None,
        "memoryMaxReason": None,
        "memoryCurrentBytes": None,
        "memoryCurrentReason": None,
        "cpuMaxRaw": None,
        "cpuMaxReason": None,
        "cpusetCpusEffective": None,
        "cpusetReason": None,
    }
    try:
        raw = (cgroup_root / "memory.max").read_text().strip()
        cgroup["memoryMaxRaw"] = raw
        if raw == "max":
            cgroup["memoryMaxReason"] = "cgroup memory limit is unlimited ('max')"
        else:
            cgroup["memoryMaxBytes"] = int(raw)
    except (OSError, ValueError) as error:
        cgroup["memoryMaxReason"] = f"unreadable: {error}"
    try:
        cgroup["memoryCurrentBytes"] = int((cgroup_root / "memory.current").read_text().strip())
    except (OSError, ValueError) as error:
        cgroup["memoryCurrentReason"] = f"unreadable: {error}"
    try:
        cgroup["cpuMaxRaw"] = (cgroup_root / "cpu.max").read_text().strip()
    except OSError as error:
        cgroup["cpuMaxReason"] = f"unreadable: {error}"
    try:
        cgroup["cpusetCpusEffective"] = (
            cgroup_root / "cpuset.cpus.effective"
        ).read_text().strip()
    except OSError as error:
        cgroup["cpusetReason"] = f"unreadable: {error}"

    cgroup["ancestorLimits"] = []
    if membership_reason is None:
        parent = cgroup_root.parent
        while parent == mount or mount in parent.parents:
            limits = {"path": str(parent)}
            for field, filename in (("memoryMaxRaw", "memory.max"), ("cpuMaxRaw", "cpu.max")):
                try:
                    limits[field] = (parent / filename).read_text().strip()
                except OSError as error:
                    limits[field] = None
                    limits[field + "Reason"] = str(error)
            cgroup["ancestorLimits"].append(limits)
            if parent == mount:
                break
            parent = parent.parent

    affinity = None
    affinity_reason = None
    try:
        affinity = sorted(os.sched_getaffinity(0))
    except (AttributeError, OSError) as error:
        affinity_reason = f"unavailable: {error}"

    memory = None
    memory_reason = None
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                memory = int(line.split()[1]) * 1024
                break
        if memory is None:
            memory_reason = "MemTotal not found"
    except (OSError, ValueError) as error:
        memory_reason = f"unreadable: {error}"

    return {
        "os": {
            "system": platform.system(),
            "release": platform.release(),
            "version": platform.version(),
            "machine": platform.machine(),
        },
        "cpuAffinity": affinity,
        "cpuAffinityReason": affinity_reason,
        "hostMemoryBytes": memory,
        "hostMemoryReason": memory_reason,
        "cgroup": cgroup,
        "pythonVersion": platform.python_version(),
    }


def shared_libraries(pid, binary_path):
    """Return distinct real mapped files excluding the measured binary.

    `/proc/<pid>/maps` is read directly; no external `ldd` execution is used.
    """
    binary_real = os.path.realpath(binary_path)
    seen = {}
    notes = []
    try:
        maps = (Path("/proc") / str(pid) / "maps").read_text()
    except OSError as error:
        return {
            "libraries": [],
            "totalUniqueBytes": None,
            "source": f"/proc/{pid}/maps",
            "reason": f"unreadable: {error}",
            "notes": [],
        }
    for line in maps.splitlines():
        parts = line.split(None, 5)
        if len(parts) < 6:
            continue
        mapped = parts[5]
        if not mapped.startswith("/"):
            continue
        if mapped.endswith(" (deleted)"):
            notes.append(f"skipped deleted mapping: {mapped}")
            continue
        real = os.path.realpath(mapped)
        if real == binary_real:
            continue
        if real in seen:
            continue
        try:
            info = os.stat(real)
            if not stat.S_ISREG(info.st_mode):
                continue
            seen[real] = {
                "path": real,
                "bytes": info.st_size,
                "sha256": measure_support.file_sha256(real),
            }
        except OSError as error:
            seen[real] = {"path": real, "bytes": None, "sha256": None, "error": str(error)}
    libraries = [seen[path] for path in sorted(seen)]
    unknown = bool(notes) or any(item["bytes"] is None for item in libraries)
    total = None if unknown else sum(item["bytes"] for item in libraries)
    return {
        "libraries": libraries,
        "totalUniqueBytes": total,
        "source": f"/proc/{pid}/maps",
        "reason": "Some mapped files could not be accounted for" if unknown else None,
        "notes": notes,
    }


def parse_gauges(text):
    """Parse Prometheus gauge lines; return only known gauge names.

    Malformed values are represented as None, never as zero.
    """
    values = {}
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        parts = stripped.split()
        if len(parts) < 2:
            continue
        name = parts[0]
        if name not in GAUGES:
            continue
        try:
            value = float(parts[1])
            values[name] = value if math.isfinite(value) else None
        except ValueError:
            values[name] = None
    return values


def fetch_gauges(management_port, timeout=0.5):
    connection = http.client.HTTPConnection("127.0.0.1", management_port, timeout=timeout)
    try:
        connection.request("GET", "/actuator/prometheus")
        response = connection.getresponse()
        body = response.read(1_000_000)
        if response.status != 200:
            raise OSError(f"metrics endpoint returned HTTP {response.status}")
        return parse_gauges(body.decode("utf-8", "replace"))
    finally:
        connection.close()


def wait_for_readiness(process, management_port, deadline_seconds, stderr_path=None):
    deadline = time.monotonic() + deadline_seconds
    last_error = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            tail = read_log_tail(stderr_path) if stderr_path else ""
            raise RuntimeError(
                f"server exited before readiness (exit code {process.returncode})"
                + (f"; stderr tail: {tail}" if tail else "")
            )
        connection = http.client.HTTPConnection("127.0.0.1", management_port, timeout=0.5)
        try:
            connection.request("GET", "/actuator/health/readiness")
            response = connection.getresponse()
            body = response.read(4096)
            if response.status == 200:
                try:
                    if json.loads(body).get("status") == "UP":
                        return
                except (ValueError, AttributeError):
                    pass
            last_error = f"HTTP {response.status}"
        except (OSError, http.client.HTTPException) as error:
            last_error = str(error)
        finally:
            connection.close()
        time.sleep(0.05)
    raise RuntimeError(f"readiness deadline exceeded; last error: {last_error}")


def effective_sync_outcome_ttl_ms(config_dump):
    """Return the keyless synchronous retention in milliseconds.

    Accepts both the historical M1 integer ``sync_outcome_ttl_ms`` and the
    precise ``sync_outcome_ttl`` object (``{"secs": N, "nanos": N}``) exposed
    by the current configuration dump. Sub-millisecond values are carried as a
    float to avoid integer truncation in the existing float-based drain timer;
    the Rust configuration and runtime retain exact ``Duration`` values. This
    Python harness does not promise arbitrary-precision timing. ``None`` means
    the dump did not report a positive, well-formed value.
    """
    if "sync_outcome_ttl" in config_dump:
        precise = config_dump.get("sync_outcome_ttl")
        if not isinstance(precise, dict):
            return None
        secs = precise.get("secs")
        nanos = precise.get("nanos")
        if type(secs) is not int or type(nanos) is not int:
            return None
        if secs < 0 or not 0 <= nanos < 1_000_000_000:
            return None
        milliseconds = secs * 1000.0 + nanos / 1_000_000.0
        return milliseconds if milliseconds > 0 else None
    legacy = config_dump.get("sync_outcome_ttl_ms")
    if type(legacy) is int and legacy > 0:
        return float(legacy)
    return None


def wait_for_drain(management_port, process, ttl_ms, grace_seconds, poll_seconds=0.1):
    deadline = time.monotonic() + ttl_ms / 1000.0 + grace_seconds
    started = time.monotonic()
    last_values = None
    last_error = None
    while True:
        if process.poll() is not None:
            last_error = f"server exited during drain (exit code {process.returncode})"
        else:
            try:
                last_values = fetch_gauges(management_port)
                last_error = None
            except (OSError, http.client.HTTPException) as error:
                last_error = str(error)
        if last_values is not None and last_error is None:
            missing = [name for name in GAUGES if name not in last_values]
            nonzero = [
                name
                for name in GAUGES
                if name in last_values and last_values[name] != 0
            ]
            if not missing and not nonzero:
                return {
                    "reachedZero": True,
                    "seconds": time.monotonic() - started,
                    "deadlineSeconds": ttl_ms / 1000.0 + grace_seconds,
                    "ttlMs": ttl_ms,
                    "graceSeconds": grace_seconds,
                    "gaugeValues": last_values,
                    "violations": [],
                    "fetchError": None,
                }
        if time.monotonic() >= deadline:
            break
        time.sleep(poll_seconds)
    violations = []
    if last_values is None:
        violations.append(f"no gauge values observed: {last_error}")
    else:
        for name in GAUGES:
            value = last_values.get(name)
            if value is None:
                violations.append(f"{name} missing or malformed")
            elif value != 0:
                violations.append(f"{name}={value}")
    if last_error is not None:
        violations.append(f"metrics fetch error: {last_error}")
    return {
        "reachedZero": False,
        "seconds": time.monotonic() - started,
        "deadlineSeconds": ttl_ms / 1000.0 + grace_seconds,
        "ttlMs": ttl_ms,
        "graceSeconds": grace_seconds,
        "gaugeValues": last_values,
        "violations": violations,
        "fetchError": last_error,
    }


class Sampler(threading.Thread):
    """Sample three PIDs and the soak gauges every 100 ms."""

    def __init__(self, pids, management_port, scope, interval=SAMPLE_INTERVAL_SECONDS):
        super().__init__(daemon=True)
        self.pids = pids
        self.management_port = management_port
        self.scope = scope
        self.interval = interval
        self.samples = []
        self.truncated = False
        self._phase = "unknown"
        self._phase_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._sample_started = None

    def set_phase(self, phase):
        with self._phase_lock:
            self._phase = phase

    def stop(self):
        self._stop_event.set()
        if self.is_alive():
            self.join(timeout=5)

    def run(self):
        self._sample_started = time.monotonic()
        while not self._stop_event.is_set():
            if len(self.samples) >= MAX_SAMPLES:
                self.truncated = True
                break
            with self._phase_lock:
                phase = self._phase
            sample = {
                "elapsedSeconds": time.monotonic() - self._sample_started,
                "wallClockSeconds": time.time(),
                "phase": phase,
                "scope": self.scope,
            }
            for label, pid in self.pids.items():
                try:
                    sample[label] = measure_support.sample_process(pid)
                except (OSError, ValueError, KeyError) as error:
                    sample[label] = {"error": f"{type(error).__name__}: {error}"}
            try:
                sample["metrics"] = fetch_gauges(self.management_port)
            except (OSError, http.client.HTTPException) as error:
                sample["metrics"] = {"error": str(error)}
            self.samples.append(sample)
            self._stop_event.wait(self.interval)


def summarize_process(samples, label):
    rows = []
    errors = 0
    for sample in samples:
        value = sample.get(label)
        if isinstance(value, dict) and "cpuSeconds" in value:
            rows.append(value)
        else:
            errors += 1
    if not rows:
        return {
            "available": False,
            "reason": "no successful process samples",
            "sampleErrors": errors,
        }
    return {
        "available": True,
        "rssPeakBytes": max(row["rssBytes"] for row in rows),
        "kernelHwmPeakBytes": max(row["kernelVmHwmBytes"] for row in rows),
        "cpuSeconds": rows[-1]["cpuSeconds"] - rows[0]["cpuSeconds"],
        "totalCpuSeconds": rows[-1]["cpuSeconds"],
        "samples": len(rows),
        "sampleErrors": errors,
    }


def summarize_sampler(sampler):
    summary = {
        "samples": len(sampler.samples),
        "truncated": sampler.truncated,
        "processes": {
            label: summarize_process(sampler.samples, label)
            for label in ("server", "upstream", "driver")
        },
        "metricErrors": sum(
            1 for sample in sampler.samples
            if "error" in sample.get("metrics", {}) or any(
                not isinstance(sample.get("metrics", {}).get(name), (int, float))
                or not math.isfinite(sample["metrics"][name]) for name in GAUGES
            )
        ),
    }
    return summary


def strip_latency_samples(load):
    result = dict(load)
    latency = dict(result.get("latencySeconds", {}))
    latency.pop("samples", None)
    result["latencySeconds"] = latency
    return result


def run_dump_config(binary, startup_arguments, timeout=30):
    completed = subprocess.run(
        [str(binary), *startup_arguments, "--dump-config"],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if completed.returncode != 0:
        raise RuntimeError(
            f"--dump-config failed with exit code {completed.returncode}: "
            f"{completed.stderr.strip()[:2000]}"
        )
    text = completed.stdout.strip()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        start = text.find("{")
        end = text.rfind("}")
        if start >= 0 and end > start:
            return json.loads(text[start : end + 1])
        raise RuntimeError(f"--dump-config did not print JSON: {text[:500]}")


def start_server(binary, startup_arguments, output, label):
    stdout_path = output / f"{label}-stdout.log"
    stderr_path = output / f"{label}-stderr.log"
    stdout = stdout_path.open("w")
    stderr = stderr_path.open("w")
    process = subprocess.Popen(
        [str(binary), *startup_arguments],
        stdout=stdout,
        stderr=stderr,
    )
    return {
        "process": process,
        "pid": process.pid,
        "stdoutPath": str(stdout_path),
        "stderrPath": str(stderr_path),
        "handles": (stdout, stderr),
    }


def stop_process(process, timeout=5.0):
    if process.poll() is not None:
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            pass
        return
    process.terminate()
    try:
        process.wait(timeout=timeout)
        return
    except subprocess.TimeoutExpired:
        pass
    process.kill()
    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        pass


def stop_server(server):
    stop_process(server["process"])
    for handle in server["handles"]:
        try:
            handle.close()
        except OSError:
            pass


def read_log_tail(path, limit=2000):
    try:
        return Path(path).read_text(errors="replace")[-limit:]
    except OSError:
        return ""


def http_json(port, method, path, payload=None, timeout=5.0):
    body = None if payload is None else json.dumps(payload, separators=(",", ":")).encode()
    headers = {} if body is None else {"Content-Type": "application/json"}
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        raw = response.read(2 * 1024 * 1024)
        return response.status, raw
    finally:
        connection.close()


def register_function(api_port, endpoint_url):
    request = {
        "name": FUNCTION_NAME,
        "image": "local/footprint-core",
        "endpointUrl": endpoint_url,
        "executionMode": "EXTERNAL",
        "concurrency": 16,
        "timeoutMs": 30000,
        "queueSize": 100,
        "maxRetries": 0,
    }
    status, raw = http_json(api_port, "POST", "/v1/functions", request)
    if status != 201:
        raise RuntimeError(
            f"function registration failed with HTTP {status}: "
            f"{raw.decode('utf-8', 'replace')[:1000]}"
        )
    return request, json.loads(raw)


def probe_invocation(api_port, envelope, expected_output):
    path = f"/v1/functions/{FUNCTION_NAME}:invoke"
    # The probe must send the exact pre-serialized envelope, not a re-encoded copy.
    connection = http.client.HTTPConnection("127.0.0.1", api_port, timeout=30.0)
    try:
        connection.request(
            "POST",
            path,
            body=envelope,
            headers={"Content-Type": "application/json"},
        )
        response = connection.getresponse()
        status = response.status
        raw = response.read(2 * 1024 * 1024)
    finally:
        connection.close()
    try:
        parsed = json.loads(raw)
    except ValueError as error:
        raise RuntimeError(f"probe response was not JSON: {error}") from error
    if status != 200:
        raise RuntimeError(f"probe invocation failed with HTTP {status}: {raw[:1000]!r}")
    if parsed.get("status") != "success" or parsed.get("output") != expected_output:
        raise RuntimeError(
            "probe invocation did not return the expected output: "
            f"{json.dumps(parsed)[:1000]}"
        )
    return {
        "httpStatus": status,
        "responseEnvelopeBytes": len(raw),
        "outputMatches": True,
    }


def _upstream_handler(expected_input, expected_output, delay_seconds, requests, invalid):
    from http.server import BaseHTTPRequestHandler

    class UpstreamHandler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def _fail(self, status=400):
            with invalid.get_lock():
                invalid.value += 1
            body = b'{"error":"invalid upstream request"}'
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length)
            if self.path != "/invoke":
                self._fail(404)
                return
            try:
                payload = json.loads(raw)
            except ValueError:
                self._fail()
                return
            if not isinstance(payload, dict) or payload.get("input") != expected_input:
                self._fail()
                return
            with requests.get_lock():
                requests.value += 1
            time.sleep(delay_seconds)
            body = json.dumps(expected_output, separators=(",", ":")).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            self._fail(404)

    return UpstreamHandler


def _upstream_main(expected_input, expected_output, delay_seconds, requests, invalid, port_pipe):
    from http.server import ThreadingHTTPServer

    handler = _upstream_handler(
        expected_input, expected_output, delay_seconds, requests, invalid
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    try:
        port_pipe.send(server.server_port)
        server.serve_forever()
    finally:
        server.server_close()


def start_upstream(expected_input, expected_output, delay_seconds, timeout=10.0):
    context = multiprocessing.get_context("fork")
    requests = context.Value("i", 0)
    invalid = context.Value("i", 0)
    recv_conn, send_conn = context.Pipe(duplex=False)
    process = context.Process(
        target=_upstream_main,
        args=(expected_input, expected_output, delay_seconds, requests, invalid, send_conn),
        daemon=True,
    )
    process.start()
    try:
        if not recv_conn.poll(timeout):
            stop_multiprocessing_process(process)
            raise RuntimeError("fake upstream did not report a loopback port")
        port = recv_conn.recv()
    except EOFError as error:
        stop_multiprocessing_process(process)
        raise RuntimeError("fake upstream exited before reporting its port") from error
    return {
        "process": process,
        "pid": process.pid,
        "port": port,
        "requests": requests,
        "invalid": invalid,
        "pipe": recv_conn,
    }


def stop_multiprocessing_process(process, timeout=5.0):
    if not process.is_alive():
        process.join(timeout=1.0)
        return
    process.terminate()
    process.join(timeout=timeout)
    if process.is_alive():
        process.kill()
        process.join(timeout=timeout)


def stop_upstream(upstream):
    stop_multiprocessing_process(upstream["process"])
    try:
        upstream["pipe"].close()
    except OSError:
        pass


def execute(arguments, artifact, output, settings, nominal):
    input_object, output_object, input_json, output_json, envelope = build_payloads()
    report = {
        "schemaVersion": 1,
        "tool": "scripts/measure_local.py",
        "toolSources": {
            name: measure_support.file_sha256(Path(__file__).parent / name)
            for name in ("measure_local.py", "measure_support.py")
        },
        "status": "failed",
        "failureReason": None,
        "conclusive": False,
        "inconclusiveReasons": [],
        "protocol": {
            "nominal": nominal,
            "shortened": not nominal,
            "smokeRequested": bool(arguments.smoke),
            "nominalDefinition": dict(NOMINAL),
            "effective": dict(settings),
            "cycleDurationNote": "cycleSeconds is a harness default; the protocol fixes five cycles and a TTL-bounded drain",
        },
        "artifact": artifact,
        "binary": {
            "path": str(Path(arguments.binary).resolve()),
            "bytes": Path(arguments.binary).stat().st_size,
            "sha256": artifact["binarySha256"],
        },
        "imageBytes": None,
        "imageBytesReason": "No distribution image was built or supplied; only the local binary was measured.",
        "host": host_identity(),
        "portStrategy": (
            "The server does not log bound addresses for port 0, so loopback ports "
            "were reserved before startup; a bind race fails the run cleanly."
        ),
        "startup": {
            "arguments": None,
            "configDump": None,
            "metricsProfile": None,
        },
        "workload": {
            "inputJsonBytes": len(input_json),
            "invocationEnvelopeBytes": len(envelope),
            "expectedOutputJsonBytes": len(output_json),
            "responseEnvelopeBytes": None,
            "upstreamDelayMs": settings["upstreamDelayMs"],
            "upstreamAddress": None,
            "connectionPolicy": "fresh connection per request (measure_support.run_load)",
            "driverPid": os.getpid(),
            "serverPid": None,
            "upstreamPid": None,
        },
        "sharedLibraries": None,
        "upstream": None,
        "registration": None,
        "trials": [],
        "median": None,
        "cycles": [],
        "cyclesSummary": None,
        "cyclesServerPid": None,
        "cyclesLogs": None,
        "rawSamples": None,
        "rawLoadResults": None,
        "reproduction": None,
    }
    raw_samples = {"trials": [], "cycles": []}
    raw_loads = {"trials": [], "cycles": []}
    upstream = None
    server = None
    sampler = None
    config_dump = None

    try:
        api_port, management_port = reserve_two_ports()
        startup_arguments = [
            "--experimental-in-memory",
            "--metrics-profile",
            "soak",
            "--listen",
            f"127.0.0.1:{api_port}",
            "--management-listen",
            f"127.0.0.1:{management_port}",
        ]
        report["startup"]["arguments"] = startup_arguments
        report["reproduction"] = {
            "dumpConfig": [str(Path(arguments.binary).resolve()), *startup_arguments, "--dump-config"],
            "server": [str(Path(arguments.binary).resolve()), *startup_arguments],
            "harness": [
                sys.executable,
                str(Path(__file__).resolve()),
                "--binary",
                str(Path(arguments.binary).resolve()),
                "--manifest",
                str(Path(arguments.manifest).resolve()),
                "--output",
                str(output),
                *(
                    []
                    if nominal
                    else [
                        "--trials", str(settings["trials"]),
                        "--idle-seconds", str(settings["idleSeconds"]),
                        "--load-seconds", str(settings["loadSeconds"]),
                        "--rate", str(settings["rate"]),
                        "--concurrency", str(settings["concurrency"]),
                        "--cycles", str(settings["cycles"]),
                        "--cycle-seconds", str(settings["cycleSeconds"]),
                        "--drain-grace-seconds", str(settings["drainGraceSeconds"]),
                        "--ready-timeout-seconds", str(settings["readyTimeoutSeconds"]),
                    ]
                ),
            ],
        }

        config_dump = run_dump_config(Path(arguments.binary), startup_arguments)
        report["startup"]["configDump"] = config_dump
        report["startup"]["metricsProfile"] = config_dump.get("metrics_profile")
        if config_dump.get("experimental_in_memory") is not True:
            raise RuntimeError("--dump-config did not report experimental_in_memory=true")
        if config_dump.get("metrics_profile") != "soak":
            raise RuntimeError("--dump-config did not report metrics_profile=soak")
        if config_dump.get("api_listen") != f"127.0.0.1:{api_port}":
            raise RuntimeError("--dump-config api_listen does not match the requested address")
        if config_dump.get("management_listen") != f"127.0.0.1:{management_port}":
            raise RuntimeError("--dump-config management_listen does not match the requested address")
        ttl_ms = effective_sync_outcome_ttl_ms(config_dump)
        if ttl_ms is None:
            raise RuntimeError(
                "--dump-config did not report a positive sync outcome retention "
                "(sync_outcome_ttl or historical sync_outcome_ttl_ms)"
            )

        upstream = start_upstream(
            input_object,
            output_object,
            settings["upstreamDelayMs"] / 1000.0,
        )
        report["workload"]["upstreamAddress"] = f"http://127.0.0.1:{upstream['port']}/invoke"
        report["workload"]["upstreamPid"] = upstream["pid"]

        for index in range(1, settings["trials"] + 1):
            server = start_server(
                Path(arguments.binary), startup_arguments, output, f"trial-{index}"
            )
            report["workload"]["serverPid"] = server["pid"]
            trial = {
                "index": index,
                "serverPid": server["pid"],
                "phases": {},
                "idleSeconds": settings["idleSeconds"],
                "logs": {
                    "stdout": server["stdoutPath"],
                    "stderr": server["stderrPath"],
                },
                "registration": None,
                "probe": None,
                "load": None,
                "drain": None,
                "processes": None,
            }
            try:
                started = time.monotonic()
                wait_for_readiness(
                    server["process"],
                    management_port,
                    settings["readyTimeoutSeconds"],
                    server["stderrPath"],
                )
                trial["phases"]["readyAt"] = {
                    "monotonicSeconds": time.monotonic() - started,
                    "wallClock": time.time(),
                }
                if report["sharedLibraries"] is None:
                    report["sharedLibraries"] = shared_libraries(
                        server["pid"], arguments.binary
                    )
                request, response = register_function(
                    api_port, f"http://127.0.0.1:{upstream['port']}/invoke"
                )
                trial["registration"] = {"request": request, "response": response}
                if report["registration"] is None:
                    report["registration"] = trial["registration"]
                for reason in registration_reasons(response):
                    report["inconclusiveReasons"].append(f"trial {index}: {reason}")
                trial["probe"] = probe_invocation(api_port, envelope, output_object)
                if report["workload"]["responseEnvelopeBytes"] is None:
                    report["workload"]["responseEnvelopeBytes"] = trial["probe"][
                        "responseEnvelopeBytes"
                    ]

                sampler = Sampler(
                    {
                        "server": server["pid"],
                        "upstream": upstream["pid"],
                        "driver": os.getpid(),
                    },
                    management_port,
                    f"trial-{index}",
                )
                sampler.set_phase("idle")
                sampler.start()
                trial["phases"]["idleStart"] = {
                    "wallClock": time.time(),
                    "monotonicSeconds": time.monotonic() - started,
                }
                time.sleep(settings["idleSeconds"])
                sampler.set_phase("load")
                trial["phases"]["loadStart"] = {
                    "wallClock": time.time(),
                    "monotonicSeconds": time.monotonic() - started,
                }
                load = measure_support.run_load(
                    f"http://127.0.0.1:{api_port}/v1/functions/{FUNCTION_NAME}:invoke",
                    envelope,
                    output_object,
                    duration=settings["loadSeconds"],
                    rate=settings["rate"],
                    concurrency=settings["concurrency"],
                    timeout=5,
                )
                trial["phases"]["loadEnd"] = {
                    "wallClock": time.time(),
                    "monotonicSeconds": time.monotonic() - started,
                }
                sampler.set_phase("drain")
                trial["phases"]["drainStart"] = {
                    "wallClock": time.time(),
                    "monotonicSeconds": time.monotonic() - started,
                }
                drain = wait_for_drain(
                    management_port,
                    server["process"],
                    ttl_ms,
                    settings["drainGraceSeconds"],
                )
                trial["phases"]["drainEnd"] = {
                    "wallClock": time.time(),
                    "monotonicSeconds": time.monotonic() - started,
                }
                sampler.stop()
                trial["processes"] = summarize_sampler(sampler)
                trial["load"] = strip_latency_samples(load)
                trial["drain"] = drain
                report["trials"].append(trial)
                raw_loads["trials"].append({"index": index, "load": load})
                raw_samples["trials"].append(
                    {
                        "index": index,
                        "samples": sampler.samples,
                        "truncated": sampler.truncated,
                    }
                )
                sampler = None
                for reason in load.get("inconclusiveReasons", []):
                    report["inconclusiveReasons"].append(f"trial {index}: {reason}")
                for violation in drain["violations"]:
                    report["inconclusiveReasons"].append(
                        f"trial {index} drain: {violation}"
                    )
                if trial["processes"]["metricErrors"]:
                    report["inconclusiveReasons"].append(
                        f"trial {index}: {trial['processes']['metricErrors']} metric sample errors"
                    )
                if trial["processes"]["truncated"]:
                    report["inconclusiveReasons"].append(f"trial {index}: samples truncated")
                for label, summary in trial["processes"]["processes"].items():
                    if not summary["available"] or summary["sampleErrors"]:
                        report["inconclusiveReasons"].append(
                            f"trial {index}: incomplete {label} process samples"
                        )
            finally:
                try:
                    if sampler is not None:
                        sampler.stop()
                        sampler = None
                finally:
                    stop_server(server)
                    server = None

        if settings["cycles"]:
            server = start_server(
                Path(arguments.binary), startup_arguments, output, "cycles"
            )
            report["workload"]["serverPid"] = server["pid"]
            report["cyclesServerPid"] = server["pid"]
            try:
                wait_for_readiness(
                    server["process"],
                    management_port,
                    settings["readyTimeoutSeconds"],
                    server["stderrPath"],
                )
                report["cyclesLogs"] = {
                    "stdout": server["stdoutPath"],
                    "stderr": server["stderrPath"],
                }
                request, response = register_function(
                    api_port, f"http://127.0.0.1:{upstream['port']}/invoke"
                )
                if report["registration"] is None:
                    report["registration"] = {"request": request, "response": response}
                for reason in registration_reasons(response):
                    report["inconclusiveReasons"].append(f"cycles: {reason}")
                probe_invocation(api_port, envelope, output_object)
                sampler = Sampler(
                    {
                        "server": server["pid"],
                        "upstream": upstream["pid"],
                        "driver": os.getpid(),
                    },
                    management_port,
                    "cycles",
                )
                sampler.set_phase("cycle-start")
                sampler.start()
                cycle_samples = []
                for index in range(1, settings["cycles"] + 1):
                    cycle = {"index": index, "load": None, "drain": None}
                    sampler.set_phase(f"cycle-{index}-load")
                    cycle_started = time.monotonic()
                    load = measure_support.run_load(
                        f"http://127.0.0.1:{api_port}/v1/functions/{FUNCTION_NAME}:invoke",
                        envelope,
                        output_object,
                        duration=settings["cycleSeconds"],
                        rate=settings["rate"],
                        concurrency=settings["concurrency"],
                        timeout=5,
                    )
                    sampler.set_phase(f"cycle-{index}-drain")
                    drain = wait_for_drain(
                        management_port,
                        server["process"],
                        ttl_ms,
                        settings["drainGraceSeconds"],
                    )
                    cycle["load"] = strip_latency_samples(load)
                    cycle["drain"] = drain
                    cycle["phaseSeconds"] = time.monotonic() - cycle_started
                    report["cycles"].append(cycle)
                    raw_loads["cycles"].append({"index": index, "load": load})
                    for reason in load.get("inconclusiveReasons", []):
                        report["inconclusiveReasons"].append(
                            f"cycle {index}: {reason}"
                        )
                    for violation in drain["violations"]:
                        report["inconclusiveReasons"].append(
                            f"cycle {index} drain: {violation}"
                        )
                sampler.stop()
                cycle_samples = sampler.samples
                cycle_processes = summarize_sampler(sampler)
                report["cyclesSummary"] = {
                    "samples": len(cycle_samples),
                    "processes": cycle_processes["processes"],
                    "metricErrors": cycle_processes["metricErrors"],
                }
                raw_samples["cycles"].append(
                    {
                        "samples": cycle_samples,
                        "truncated": sampler.truncated,
                    }
                )
                sampler = None
                if cycle_processes["metricErrors"] or cycle_processes["truncated"]:
                    report["inconclusiveReasons"].append("cycles: incomplete metric samples")
                for label, summary in cycle_processes["processes"].items():
                    if not summary["available"] or summary["sampleErrors"]:
                        report["inconclusiveReasons"].append(
                            f"cycles: incomplete {label} process samples"
                        )
            finally:
                try:
                    if sampler is not None:
                        sampler.stop()
                        sampler = None
                finally:
                    stop_server(server)
                    server = None

        invalid_requests = upstream["invalid"].value
        if invalid_requests:
            report["inconclusiveReasons"].append(
                f"fake upstream rejected {invalid_requests} request(s)"
            )
        report["upstream"] = {
            "requests": upstream["requests"].value,
            "invalidRequests": invalid_requests,
        }
        if upstream["requests"].value == 0:
            report["inconclusiveReasons"].append(
                "fake upstream observed no requests; expected output path not exercised"
            )

        report["trials"].sort(key=lambda trial: trial["index"])
        if report["trials"]:
            report["median"] = median_summary(report["trials"])
        if report["sharedLibraries"]["totalUniqueBytes"] is None:
            report["inconclusiveReasons"].append("incomplete shared-library accounting")
        report["conclusive"] = not report["inconclusiveReasons"]
        report["status"] = "completed"
    except KeyboardInterrupt:
        report["status"] = "failed"
        report["failureReason"] = "interrupted by SIGINT"
        report["conclusive"] = False
    except Exception as error:  # noqa: BLE001 - report every failure honestly
        report["status"] = "failed"
        report["failureReason"] = f"{type(error).__name__}: {error}"
        report["conclusive"] = False
    finally:
        try:
            if sampler is not None:
                sampler.stop()
        finally:
            try:
                if server is not None:
                    stop_server(server)
            finally:
                if upstream is not None:
                    stop_upstream(upstream)
        if config_dump is not None:
            report["startup"]["configDump"] = config_dump

    report["inconclusiveReasons"] = sorted(set(report["inconclusiveReasons"]))
    write_outputs(output, report, raw_samples, raw_loads, artifact, config_dump)
    return 0 if report["status"] == "completed" else 1


def registration_reasons(response):
    reasons = []
    if response.get("effectiveExecutionMode") != "EXTERNAL":
        reasons.append("registration did not resolve EXTERNAL execution")
    if response.get("maxRetries") != 0:
        reasons.append("registration did not resolve maxRetries=0")
    if response.get("concurrency") != 16:
        reasons.append("registration did not resolve concurrency=16")
    return reasons


def median_summary(trials):
    def collect(path):
        values = []
        for trial in trials:
            current = trial
            for part in path:
                current = (current or {}).get(part) if isinstance(current, dict) else None
            if isinstance(current, (int, float)):
                values.append(current)
        return statistics.median(values) if values else None

    return {
        "sampledRssPeakBytes": collect(("processes", "processes", "server", "rssPeakBytes")),
        "kernelHwmPeakBytes": collect(
            ("processes", "processes", "server", "kernelHwmPeakBytes")
        ),
        "cpuSeconds": collect(("processes", "processes", "server", "cpuSeconds")),
        "latencySeconds": {
            "p50": collect(("load", "latencySeconds", "p50")),
            "p95": collect(("load", "latencySeconds", "p95")),
            "p99": collect(("load", "latencySeconds", "p99")),
        },
    }


def _write_json(path, value):
    data = json.dumps(value, indent=2, sort_keys=True, allow_nan=False).encode()
    path.write_bytes(data)
    return hashlib.sha256(data).hexdigest()


def write_outputs(output, report, raw_samples, raw_loads, artifact, config_dump):
    _write_json(output / "artifact-manifest.json", artifact)
    if config_dump is not None:
        _write_json(output / "config-dump.json", config_dump)
    samples_path = output / "raw-samples.json"
    loads_path = output / "raw-load-results.json"
    samples_sha = _write_json(samples_path, raw_samples)
    loads_sha = _write_json(loads_path, raw_loads)
    report["rawSamples"] = {"path": samples_path.name, "sha256": samples_sha}
    report["rawLoadResults"] = {"path": loads_path.name, "sha256": loads_sha}
    _write_json(output / "report.json", report)

def build_parser():
    parser = argparse.ArgumentParser(
        description="Measure the local NanoFaaS Rust core binary footprint."
    )
    parser.add_argument("--binary", required=True, help="path to the supplied server binary")
    parser.add_argument("--manifest", required=True, help="artifact manifest JSON path")
    parser.add_argument("--output", required=True, help="new or empty output directory")
    parser.add_argument("--trials", type=int, default=None)
    parser.add_argument("--idle-seconds", type=float, default=None)
    parser.add_argument("--load-seconds", type=float, default=None)
    parser.add_argument("--rate", type=float, default=None)
    parser.add_argument("--concurrency", type=int, default=None)
    parser.add_argument("--cycles", type=int, default=None)
    parser.add_argument("--cycle-seconds", type=float, default=None)
    parser.add_argument("--drain-grace-seconds", type=float, default=None)
    parser.add_argument("--ready-timeout-seconds", type=float, default=None)
    parser.add_argument(
        "--smoke",
        action="store_true",
        help="use short settings; the report records them and never claims the nominal protocol",
    )
    return parser


def main(argv=None):
    parser = build_parser()
    arguments = parser.parse_args(argv)
    try:
        settings, nominal = resolve_settings(arguments)
    except UsageError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    try:
        artifact = measure_support.verify_artifact(arguments.binary, arguments.manifest)
    except (ValueError, OSError, json.JSONDecodeError) as error:
        print(f"error: artifact verification failed: {error}", file=sys.stderr)
        return 2
    if artifact.get("requestedModules") or artifact.get("effectiveModules"):
        print(
            "error: core benchmark requires an empty requested/effective module profile",
            file=sys.stderr,
        )
        return 2
    try:
        output = prepare_output(arguments.output)
    except UsageError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    except OSError as error:
        print(f"error: cannot prepare output directory: {error}", file=sys.stderr)
        return 2
    return execute(arguments, artifact, output, settings, nominal)


if __name__ == "__main__":
    sys.exit(main())
