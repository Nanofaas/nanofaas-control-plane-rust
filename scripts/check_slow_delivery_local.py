"""Bounded local ownership probe, NOT a release footprint benchmark."""
import argparse
import hashlib
import http.client
import http.server
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time


class Upstream(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    requests = 0
    counter_lock = threading.Lock()
    def log_message(self, *_):
        pass
    def do_POST(self):
        with self.counter_lock:
            type(self).requests += 1
        self.rfile.read(int(self.headers['Content-Length']))
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(self.body)))
        self.end_headers()
        self.wfile.write(self.body)


def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def http_request(port_number, method, path, body=None):
    conn = http.client.HTTPConnection('127.0.0.1', port_number, timeout=5)
    try:
        conn.request(method, path, body, {'Content-Type': 'application/json'})
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def memory(pid):
    status = Path(f'/proc/{pid}/status').read_text()
    return {key: int(next(line.split()[1] for line in status.splitlines() if line.startswith(key + ':'))) * 1024 for key in ['VmRSS', 'VmHWM']}


def metrics(management):
    status, body = http_request(management, 'GET', '/actuator/prometheus')
    assert status == 200
    return {parts[0]: int(parts[1]) for line in body.decode().splitlines() if line and not line.startswith('#') and len(parts := line.split()) == 2}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--report', required=True, type=Path)
    parser.add_argument('--clients', type=int, default=12)
    parser.add_argument('--payload-bytes', type=int, default=8 * 1024 * 1024)
    parser.add_argument('--distinct', action='store_true', help='Use separate unkeyed executions')
    parser.add_argument('--status', action='store_true', help='Read one retained execution status instead of invoking')
    parser.add_argument('--source-ref', default='unspecified', help='Source label supplied by the caller')
    args = parser.parse_args()
    if not 1 <= args.clients <= 32 or not 1 <= args.payload_bytes <= 12 * 1024 * 1024:
        parser.error('Probe bounds: 1..32 clients, 1..12 MiB payload per client')
    if args.status and (args.distinct or args.payload_bytes > 8 * 1024 * 1024):
        parser.error('Status probe requires one keyed result of at most 8 MiB')
    if args.report.exists():
        parser.error('Report already exists; choose a fresh path')
    binary = args.binary.resolve(strict=True)
    report_path = args.report.resolve()
    Upstream.body = b'"' + b'x' * args.payload_bytes + b'"'
    Upstream.requests = 0
    upstream = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Upstream)
    upstream.daemon_threads = True
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    api, management = port(), port()
    while management == api:
        management = port()
    clients = []
    report = {'kind': 'local slow-consumer diagnostic, not release footprint', 'sourceRef': args.source_ref, 'distinct': args.distinct, 'binarySha256': hashlib.sha256(binary.read_bytes()).hexdigest(), 'scriptSha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(), 'clients': args.clients, 'outputBytesPerInvocation': args.payload_bytes, 'clientReceiveBufferRequested': 4096}
    with tempfile.TemporaryFile() as logs:
        child = subprocess.Popen([str(binary), '--experimental-in-memory', '--listen', f'127.0.0.1:{api}', '--management-listen', f'127.0.0.1:{management}', '--metrics-profile', 'soak'], env={}, stdout=logs, stderr=logs)
        try:
            deadline = time.monotonic() + 10
            while True:
                try:
                    assert http_request(management, 'GET', '/actuator/health')[0] == 200
                    break
                except (OSError, AssertionError):
                    if child.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError('server did not become ready')
                    time.sleep(.025)
            report['idle'] = memory(child.pid)
            report['metadataRouteStatus'] = http_request(api, 'GET', '/modules/build-metadata')[0]
            status, body = http_request(api, 'POST', '/v1/functions', json.dumps({'name': 'slow-reader', 'image': 'unused', 'executionMode': 'EXTERNAL', 'endpointUrl': f'http://127.0.0.1:{upstream.server_port}/', 'concurrency': args.clients, 'timeoutMs': 60000, 'maxRetries': 0}).encode())
            assert status == 201, (status, body)
            if args.status:
                seed = http.client.HTTPConnection('127.0.0.1', api, timeout=30)
                try:
                    seed.request('POST', '/v1/functions/slow-reader:invoke', b'{"input":1}', {'Content-Type':'application/json','Idempotency-Key':'status-probe'})
                    result = seed.getresponse()
                    assert result.status == 200
                    selected = json.loads(result.read())
                    execution_id = selected['executionId']
                    assert len(selected['output']) == args.payload_bytes
                    del selected
                finally:
                    seed.close()
                report['beforeStatusReads'] = memory(child.pid)
                report['mode'] = 'terminal-status'
                request = f'GET /v1/executions/{execution_id} HTTP/1.1\r\nHost: 127.0.0.1:{api}\r\nConnection: close\r\n\r\n'.encode()
            else:
                report['mode'] = 'invocation'
                request_body = b'{"input":1}'
                key_header = '' if args.distinct else 'Idempotency-Key: slow-reader-key\r\n'
                request = f'POST /v1/functions/slow-reader:invoke HTTP/1.1\r\nHost: 127.0.0.1:{api}\r\nContent-Type: application/json\r\n{key_header}Content-Length: {len(request_body)}\r\nConnection: close\r\n\r\n'.encode() + request_body
            for _ in range(args.clients):
                sock = socket.socket()
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
                sock.settimeout(90)
                sock.connect(('127.0.0.1', api))
                clients.append(sock)
                sock.sendall(request)
            report['responses'] = []
            for sock in clients:
                header = bytearray()
                while not header.endswith(b'\r\n\r\n'):
                    chunk = sock.recv(1)
                    assert chunk, 'response closed before headers'
                    header.extend(chunk)
                    assert len(header) < 16384
                lines = header.decode('latin-1').split('\r\n')
                assert lines[0].startswith('HTTP/1.1 200'), lines[0]
                length = next(int(line.split(':', 1)[1]) for line in lines if line.lower().startswith('content-length:'))
                report['responses'].append({'status': 200, 'contentLength': length, 'bodyReadBytes': 0})
            deadline = time.monotonic() + 10
            while True:
                snapshot = metrics(management)
                keys = ['execution_in_flight_records', 'invocation_execution_reservations', 'invocation_canonical_input_bytes', 'execution_waiters_retained']
                if all(snapshot[key] == 0 for key in keys):
                    break
                assert time.monotonic() < deadline, snapshot
                time.sleep(.025)
            report['whileResponseBodiesHeld'] = {'memory': memory(child.pid), 'metrics': snapshot, 'healthStatus': http_request(management, 'GET', '/actuator/health')[0]}
            for sock in clients:
                sock.close()
            clients.clear()
            time.sleep(.25)
            report['afterClientClose'] = {'memory': memory(child.pid), 'metrics': metrics(management)}
            report['upstreamRequests'] = Upstream.requests
            assert Upstream.requests == (args.clients if args.distinct else 1), 'unexpected upstream dispatch count'
            assert all(report['afterClientClose']['metrics'][key] == 0 for key in keys)
            report['success'] = True
        finally:
            for sock in clients:
                sock.close()
            child.terminate()
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
            upstream.shutdown()
            upstream.server_close()
            report['serverExitCode'] = child.returncode
            report_path.write_text(json.dumps(report, indent=2) + '\n')
    assert report['serverExitCode'] == 0, report['serverExitCode']
    print(json.dumps({key: value for key, value in report.items() if key != 'responses'}, indent=2))

if __name__ == '__main__':
    main()
