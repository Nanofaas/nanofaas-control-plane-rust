"""Bounded Linux incomplete-body diagnostic, not a release footprint benchmark."""
import argparse
import hashlib
import http.client
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def get(port, path):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=2)
    try:
        conn.request('GET', path, headers={'Connection': 'close'})
        response = conn.getresponse()
        return response.status, response.read().decode()
    finally:
        conn.close()


def snapshot(pid, management):
    lines = Path(f'/proc/{pid}/status').read_text().splitlines()
    rss = int(next(line.split()[1] for line in lines if line.startswith('VmRSS:'))) * 1024
    status, body = get(management, '/actuator/prometheus')
    assert status == 200
    names = {'invocation_canonical_input_bytes', 'invocation_execution_reservations',
             'execution_in_flight_records', 'execution_waiters_retained'}
    gauges = {parts[0]: int(parts[1]) for line in body.splitlines()
              if len(parts := line.split()) == 2 and parts[0] in names}
    assert set(gauges) == names and all(value == 0 for value in gauges.values()), gauges
    health = get(management, '/actuator/health')[0]
    assert health == 200
    return {'rssBytes': rss, 'gauges': gauges, 'health': health}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--report', required=True, type=Path)
    parser.add_argument('--source-ref', required=True)
    parser.add_argument('--clients', type=int, default=32)
    parser.add_argument('--body-bytes', type=int, default=1024 * 1024)
    args = parser.parse_args()
    if not 1 <= args.clients <= 32 or not 2 <= args.body_bytes <= 1024 * 1024:
        parser.error('Probe bounds: 1..32 clients, 2 bytes..1 MiB per body')
    if args.report.exists():
        parser.error('Report exists; choose a fresh path')
    binary = args.binary.resolve(strict=True)
    api, management = free_port(), free_port()
    while api == management:
        management = free_port()
    report = {'binarySha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
              'scriptSha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              'sourceRef': args.source_ref, 'scope': __doc__,
              'canonicalInputBudgetBytes': 1048576, 'ingressLimitBytes': args.body_bytes,
              'requestedConnections': args.clients, 'sentBodyBytesEach': args.body_bytes - 1}
    sockets = []
    with tempfile.TemporaryFile() as logs:
        child = subprocess.Popen([
            str(binary), '--experimental-in-memory', '--listen', f'127.0.0.1:{api}',
            '--management-listen', f'127.0.0.1:{management}', '--metrics-profile', 'soak',
            '--nanofaas.invocation-capacity.canonical-input-bytes-global=1048576',
            '--nanofaas.invocation-capacity.canonical-input-bytes-per-function=1048576',
            f'--nanofaas.invocation-capacity.ingress-body-bytes={args.body_bytes}',
        ], env={}, stdout=logs, stderr=logs)
        try:
            deadline = time.monotonic() + 10
            while True:
                try:
                    assert get(management, '/actuator/health')[0] == 200
                    break
                except OSError:
                    if child.poll() is not None or time.monotonic() >= deadline:
                        raise
                    time.sleep(.025)
            report['before'] = snapshot(child.pid, management)
            payload = b'x' * (args.body_bytes - 1)
            for _ in range(args.clients):
                sock = socket.create_connection(('127.0.0.1', api), timeout=2)
                sockets.append(sock)
                sock.sendall((
                    'POST /v1/functions/missing:invoke HTTP/1.1\r\nHost: localhost\r\n'
                    'Content-Type: application/json\r\n'
                    f'Content-Length: {args.body_bytes}\r\nExpect: 100-continue\r\n\r\n'
                ).encode())
                interim = b''
                while not interim.endswith(b'\r\n\r\n'):
                    part = sock.recv(1)
                    assert part, 'early close'
                    interim += part
                    assert len(interim) < 1024
                assert interim.startswith(b'HTTP/1.1 100'), interim
                sock.sendall(payload)
            # A bounded settling interval, not proof that TCP buffers are empty.
            time.sleep(.5)
            report['heldConnections'] = len(sockets)
            report['held'] = snapshot(child.pid, management)
            for sock in sockets:
                sock.close()
            sockets.clear()
            time.sleep(.5)
            report['afterClose'] = snapshot(child.pid, management)
        finally:
            for sock in sockets:
                sock.close()
            child.terminate()
            try:
                report['exitCode'] = child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise
            finally:
                logs.seek(0)
                args.report.with_suffix('.log').write_bytes(logs.read())
                args.report.write_text(json.dumps(report, indent=2) + '\n')
        assert report['exitCode'] == 0, report
    print(json.dumps(report))


if __name__ == '__main__':
    main()
