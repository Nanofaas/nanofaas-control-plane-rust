"""Linux process sampling and bounded HTTP load for local footprint measurements.

The benchmark orchestrator and artifact generation are integrated in Tasks 4–5.
These helpers never start or terminate the process being sampled.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import re
import threading
import time
from urllib.parse import urlsplit


def sample_process(pid):
    root = Path('/proc') / str(pid)
    status = {}
    for line in (root / 'status').read_text().splitlines():
        if line.startswith(('VmRSS:', 'VmHWM:')):
            name, number, unit = line.split()
            if unit != 'kB':
                raise ValueError(f'Unexpected proc memory unit: {unit}')
            status[name.rstrip(':')] = int(number) * 1024
    # The comm field can contain spaces and parentheses: split after its final ')'.
    fields = (root / 'stat').read_text().rsplit(')', 1)[1].split()
    return {
        'rssBytes': status['VmRSS'],
        'kernelVmHwmBytes': status['VmHWM'],
        'cpuSeconds': (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK'),
    }


def file_sha256(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def verify_artifact(binary, manifest):
    artifact = json.loads(Path(manifest).read_text())
    if type(artifact.get('schemaVersion')) is not int or artifact['schemaVersion'] != 1:
        raise ValueError('Unsupported artifact schemaVersion')
    for field in ('sourceCommit', 'lockfileSha256', 'target', 'rustcVersion', 'profile', 'tls', 'binarySha256'):
        if not isinstance(artifact.get(field), str) or not artifact[field]:
            raise ValueError(f'Missing artifact field: {field}')
    for field, length in (('sourceCommit', 40), ('lockfileSha256', 64), ('binarySha256', 64)):
        if not re.fullmatch('[0-9a-f]{' + str(length) + '}', artifact[field]):
            raise ValueError(f'Invalid artifact hash: {field}')
    for field in ('requestedModules', 'effectiveModules', 'dependencyFeatures'):
        values = artifact.get(field)
        if not isinstance(values, list) or not all(isinstance(value, str) for value in values):
            raise ValueError(f'Invalid artifact modules/features: {field}')
        if len(set(values)) != len(values):
            raise ValueError(f'Duplicate artifact modules/features: {field}')
    if set(artifact['requestedModules']) != set(artifact['effectiveModules']):
        raise ValueError('Artifact requested/effective modules differ')
    if file_sha256(binary) != artifact['binarySha256']:
        raise ValueError('Binary hash does not match artifact manifest')
    return artifact


def run_load(url, body, expected_output, *, duration, rate, concurrency, timeout=5):
    """Offer a fixed-rate workload, never queue more than concurrency operations.

    offered counts scheduled arrivals, attempted includes connect failures, sent
    counts successful HTTP request writes, completed counts full HTTP responses.
    rejected is a subset of completed; errors counts transport failures.
    responseErrors counts other unsuccessful or unexpected HTTP responses.
    lateArrivals and concurrencySkipped explain scheduled slots the driver never attempted.
    """
    if any(not math.isfinite(value) or value <= 0 for value in (duration, rate, timeout)):
        raise ValueError('Duration, rate and timeout must be positive finite values')
    if type(concurrency) is not int or concurrency <= 0:
        raise ValueError('Concurrency must be a positive integer')
    offered = math.floor(duration * rate + 1e-9)
    if offered == 0:
        raise ValueError('Workload schedules no requests')
    endpoint = urlsplit(url)
    host = endpoint.hostname
    if endpoint.scheme not in ('http', 'https') or not host:
        raise ValueError('Workload requires an HTTP(S) URL')
    port = endpoint.port
    connection_type = http.client.HTTPSConnection if endpoint.scheme == 'https' else http.client.HTTPConnection
    path = endpoint.path or '/'
    if endpoint.query:
        path += '?' + endpoint.query
    counters = dict(offered=offered, attempted=0, sent=0, completed=0, rejected=0, errors=0,
                    responseErrors=0, lateArrivals=0, concurrencySkipped=0)
    latencies = []
    lock = threading.Lock()
    slots = threading.BoundedSemaphore(concurrency)

    def invoke():
        began = time.monotonic()
        connection = None
        try:
            connection = connection_type(host, port, timeout=timeout)
            connection.request('POST', path, body=body, headers={'Content-Type': 'application/json'})
            with lock:
                counters['sent'] += 1
            response = connection.getresponse()
            payload = response.read(16 * 1024 * 1024 + 1)
            rejected = response.status in (429, 503)
            invalid = len(payload) > 16 * 1024 * 1024
            if not rejected and not invalid:
                try:
                    envelope = json.loads(payload)
                    invalid = response.status != 200 or envelope.get('status') != 'success' or envelope.get('output') != expected_output
                except (ValueError, AttributeError):
                    invalid = True
            with lock:
                counters['completed'] += 1
                counters['rejected'] += int(rejected)
                counters['responseErrors'] += int(invalid)
        except (OSError, http.client.HTTPException):
            with lock:
                counters['errors'] += 1
        finally:
            if connection is not None:
                connection.close()
            with lock:
                latencies.append(time.monotonic() - began)
            slots.release()

    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        for index in range(offered):
            scheduled = started + index / rate
            remaining = scheduled - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            # Missed arrivals are counted, not replayed later as a catch-up burst.
            if time.monotonic() > scheduled + 1 / rate:
                counters['lateArrivals'] += 1
                continue
            if slots.acquire(blocking=False):
                with lock:
                    counters['attempted'] += 1
                executor.submit(invoke)
            else:
                counters['concurrencySkipped'] += 1
        remaining = started + duration - time.monotonic()
        if remaining > 0:
            time.sleep(remaining)
        offering_finished = time.monotonic()
    finished = time.monotonic()
    reasons = []
    if counters['sent'] != offered:
        reasons.append('Offered request rate was not sustained')
    if counters['rejected'] or counters['errors'] or counters['responseErrors']:
        reasons.append('Workload had rejections, transport errors or unexpected responses')
    if counters['attempted'] != counters['completed'] + counters['errors']:
        reasons.append('Some attempts have no recorded completion')
    ordered = sorted(latencies)
    def percentile(fraction):
        return ordered[min(len(ordered)-1, math.ceil(len(ordered)*fraction)-1)] if ordered else None
    return {
        **counters,
        'outstanding': counters['attempted'] - counters['completed'] - counters['errors'],
        'elapsedSeconds': finished - started,
        'offeringSeconds': offering_finished - started,
        'drainSeconds': finished - offering_finished,
        'latencySeconds': {'p50': percentile(.50), 'p95': percentile(.95), 'p99': percentile(.99), 'samples': latencies},
        'inconclusiveReasons': reasons,
    }
