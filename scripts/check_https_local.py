#!/usr/bin/env python3
"""Exercise real Rust outbound TLS locally, without changing system trust.

Usage: python3 scripts/check_https_local.py --binary target/debug/nanofaas-control-plane
Requires Python's ssl module and the openssl executable. Certificates and keys
are ephemeral; SSL_CERT_FILE affects only the child being tested.
"""
import argparse
from contextlib import contextmanager
import http.client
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


def http_json(port, method, path, body=None):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=4)
    try:
        connection.request(method, path, None if body is None else json.dumps(body),
                           {'Content-Type': 'application/json'})
        response = connection.getresponse()
        payload = response.read(1024 * 1024)
        return response.status, json.loads(payload) if payload else None
    finally:
        connection.close()


@contextmanager
def server(binary, root, trusted):
    # Hold both reservations until launch; a bind race is a test failure.
    reservations = [socket.socket(), socket.socket()]
    try:
        for reservation in reservations:
            reservation.bind(('127.0.0.1', 0))
        api, management = [reservation.getsockname()[1] for reservation in reservations]
    finally:
        for reservation in reservations:
            reservation.close()
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith('NANOFAAS_') and key.lower() not in
                   ('http_proxy', 'https_proxy', 'all_proxy', 'no_proxy')}
    environment['SSL_CERT_FILE'] = str(root / ('ca.pem' if trusted else 'other-ca.pem'))
    environment['SSL_CERT_DIR'] = str(root / 'empty-trust')
    with tempfile.TemporaryFile() as logs:
        child = subprocess.Popen([str(binary), '--experimental-in-memory',
                                  '--listen', f'127.0.0.1:{api}',
                                  '--management-listen', f'127.0.0.1:{management}'],
                                 env=environment, stdout=logs, stderr=logs)
        try:
            deadline = time.monotonic() + 8
            while True:
                if child.poll() is not None:
                    logs.seek(0)
                    raise RuntimeError(f'Server exited: {logs.read().decode()}')
                try:
                    if http_json(management, 'GET', '/actuator/health')[0] == 200:
                        break
                except (OSError, http.client.HTTPException):
                    pass
                if time.monotonic() >= deadline:
                    raise TimeoutError('Server readiness deadline exceeded')
                time.sleep(.02)
            yield api
        finally:
            child.terminate()
            try:
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=3)


def verify(binary):
    with tempfile.TemporaryDirectory(prefix='nanofaas-https-') as temporary:
        root = Path(temporary)
        (root / 'empty-trust').mkdir()
        def openssl(*arguments):
            subprocess.run(['openssl', *arguments], cwd=root, check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=15)
        for name in ('ca', 'other-ca'):
            openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                    '-subj', f'/CN=NanoFaaS ephemeral {name}', '-keyout', f'{name}.key',
                    '-out', f'{name}.pem', '-addext', 'basicConstraints=critical,CA:TRUE',
                    '-addext', 'keyUsage=critical,keyCertSign,cRLSign')
        openssl('req', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost',
                '-keyout', 'server.key', '-out', 'server.csr')
        (root / 'extensions').write_text(
            'subjectAltName=DNS:localhost\nbasicConstraints=critical,CA:FALSE\n'
            'keyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n')
        openssl('x509', '-req', '-in', 'server.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key',
                '-CAcreateserial', '-days', '1', '-extfile', 'extensions', '-out', 'server.pem')
        requests = []
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                requests.append(json.loads(self.rfile.read(int(self.headers['Content-Length']))))
                payload = b'{"transport":"TLS"}'
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            def log_message(self, *_):
                pass
        upstream = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(root / 'server.pem', root / 'server.key')
        upstream.socket = context.wrap_socket(upstream.socket, server_side=True)
        thread = threading.Thread(target=upstream.serve_forever, daemon=True)
        thread.start()
        results = []
        try:
            for name, trusted, host, expected in (
                ('trusted', True, 'localhost', 200),
                ('untrusted', False, 'localhost', 502),
                ('wrong-host', True, '127.0.0.1', 502),
            ):
                before = len(requests)
                with server(binary, root, trusted) as api:
                    status, registration = http_json(api, 'POST', '/v1/functions', {
                        'name': name, 'image': 'unused', 'executionMode': 'EXTERNAL',
                        'maxRetries': 0, 'timeoutMs': 2000,
                        'endpointUrl': f'https://{host}:{upstream.server_port}/'})
                    if status != 201:
                        raise AssertionError((name, 'registration', status, registration))
                    status, answer = http_json(api, 'POST', f'/v1/functions/{name}:invoke',
                                               {'input': {'check': name}})
                    if status != expected:
                        raise AssertionError((name, status, answer))
                    if expected == 200:
                        if answer.get('output') != {'transport': 'TLS'}:
                            raise AssertionError(answer)
                        if len(requests) != before + 1 or requests[-1]['input'] != {'check': name}:
                            raise AssertionError('TLS upstream did not receive expected input')
                    elif len(requests) != before:
                        raise AssertionError('Invalid TLS endpoint received an application request')
                    results.append({'case': name, 'status': status})
        finally:
            upstream.shutdown()
            upstream.server_close()
            thread.join(timeout=3)
        return results


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    arguments = parser.parse_args()
    binary = arguments.binary.resolve(strict=True)
    print(json.dumps({'binary': str(binary), 'checks': verify(binary)}, indent=2))
