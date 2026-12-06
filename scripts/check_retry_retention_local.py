"""Bounded local retry-error retention diagnostic; not nominal footprint acceptance."""
import argparse
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import threading
import time

from check_sdk_rust_local import child, request
from measure_local import fetch_gauges

BODY = b'x' * (8 * 1024 * 1024)


def memory(pid):
    fields = dict(line.split(':', 1) for line in Path(f'/proc/{pid}/status').read_text().splitlines())
    return {name: int(fields[name].split()[0]) * 1024 for name in ('VmRSS', 'VmHWM')}


def two_ports():
    with socket.socket() as a, socket.socket() as b:
        a.bind(('127.0.0.1', 0)); b.bind(('127.0.0.1', 0))
        return a.getsockname()[1], b.getsockname()[1]


def wait_until(predicate):
    deadline = time.monotonic() + 10
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError('diagnostic condition not reached within 10 seconds')
        time.sleep(.025)


def trial(binary, count):
    ids, sent = [], []
    lock = threading.Lock()

    class Upstream(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def log_message(self, *_):
            pass
        def do_POST(self):
            self.connection.settimeout(10)
            self.rfile.read(int(self.headers['Content-Length']))
            with lock:
                ids.append(self.headers['X-Execution-Id'])
            self.send_response(503)
            self.send_header('Content-Type', 'text/plain; charset=UTF-8')
            self.send_header('Content-Length', str(len(BODY)))
            self.send_header('Retry-After', '60')
            self.end_headers()
            self.wfile.write(BODY)
            self.wfile.flush()
            with lock:
                sent.append(1)

    upstream = ThreadingHTTPServer(('127.0.0.1', 0), Upstream)
    upstream.daemon_threads = True
    thread = threading.Thread(target=upstream.serve_forever, daemon=True)
    thread.start()
    api, management = two_ports()
    result = {'executions': count, 'errorBytesEach': len(BODY), 'callerStatuses': []}
    command = [str(binary), '--experimental-in-memory', '--listen', f'127.0.0.1:{api}',
               '--management-listen', f'127.0.0.1:{management}', '--metrics-profile', 'soak',
               '--nanofaas.execution-store.max-lifetime=120s']
    try:
        with child(command, {}, management, '/actuator/health') as process:
            result['idle'] = memory(process.pid)
            status, response = request(api, 'POST', '/v1/functions', {
                'name': 'retry-memory', 'image': 'unused', 'executionMode': 'EXTERNAL',
                'endpointUrl': f'http://127.0.0.1:{upstream.server_port}/',
                'concurrency': count, 'timeoutMs': 30000, 'maxRetries': 1})
            assert status == 201, (status, response)
            started = time.monotonic()
            for i in range(count):
                status, response = request(api, 'POST', '/v1/functions/retry-memory:invoke',
                                           {'input': i}, {'X-Timeout-Ms': '10'})
                assert status == 408, (status, response)
                result['callerStatuses'].append(status)
            wait_until(lambda: len(sent) == count)
            assert len(ids) == len(set(ids)) == count
            def queued():
                return all(request(api, 'GET', f'/v1/executions/{eid}')[1]['status'] == 'queued'
                           for eid in list(ids))
            wait_until(queued)
            wait_until(lambda: fetch_gauges(management, timeout=5)['execution_waiters_retained'] == 0)
            time.sleep(.1)
            result['queued'] = {'memory': memory(process.pid), 'metrics': fetch_gauges(management, timeout=5),
                                'elapsedSeconds': time.monotonic() - started,
                                'allStatusQueued': queued(), 'upstreamDispatches': len(ids)}
            assert result['queued']['metrics']['execution_in_flight_records'] == count
            assert result['queued']['elapsedSeconds'] < 30, 'retry window no longer controlled'
            time.sleep(2)
            result['queuedAfterTwoSeconds'] = {
                'memory': memory(process.pid), 'metrics': fetch_gauges(management, timeout=5),
                'allStatusQueued': queued(), 'upstreamDispatches': len(ids)}
            assert result['queuedAfterTwoSeconds']['allStatusQueued']
            assert len(ids) == count
            for eid in list(ids):
                status, response = request(api, 'POST', f'/v1/internal/executions/{eid}:complete',
                                           {'success': True, 'output': 'done'}, {'X-Dispatch-Attempt': '2'})
                assert status == 204, (status, response)
            def drained():
                snapshot = fetch_gauges(management, timeout=5)
                return all(snapshot[name] == 0 for name in ('execution_in_flight_records',
                    'invocation_execution_reservations', 'invocation_canonical_input_bytes', 'execution_waiters_retained'))
            wait_until(drained)
            assert all(request(api, 'GET', f'/v1/executions/{eid}')[1]['status'] == 'success' for eid in ids)
            time.sleep(.25)
            result['afterCallbacks'] = {'memory': memory(process.pid), 'metrics': fetch_gauges(management, timeout=5),
                                        'upstreamDispatches': len(ids)}
            assert len(ids) == count, 'no second physical dispatch should occur before the 60s hint'
        result['exitCode'] = process.returncode
        assert process.returncode == 0
        return result
    finally:
        upstream.shutdown(); upstream.server_close(); thread.join(timeout=5)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--report', required=True, type=Path)
    parser.add_argument('--source', required=True, help='Source commit of the supplied frozen binary')
    args = parser.parse_args()
    binary = args.binary.resolve()
    report = {'kind': 'retry retention diagnostic, not nominal footprint', 'source': args.source,
              'binarySha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
              'scriptSha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              'retryAfterSeconds': 60, 'trials': []}
    try:
        for count in (1, 4, 12):
            report['trials'].append(trial(binary, count))
            print(json.dumps(report['trials'][-1]), flush=True)
        report['success'] = True
    finally:
        args.report.write_text(json.dumps(report, indent=2) + '\n')
