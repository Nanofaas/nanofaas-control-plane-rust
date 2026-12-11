#!/usr/bin/env python3
"""Check an upstream one-shot watchdog against a live Rust control plane."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shlex
import socket
import subprocess
import sys
import threading
import time

from sdk_process_check import callback_observer, child, request


@contextmanager
def dispatch_gate():
    accepted = threading.Event()
    release = threading.Event()
    records = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            self.connection.settimeout(5)
            self.rfile.read(int(self.headers['Content-Length']))
            records.append(self.headers['X-Execution-Id'])
            accepted.set()
            if not release.wait(10):
                self.send_error(504)
                return
            body = b'"late HTTP response"'
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server.server_port, accepted, release, records
        finally:
            release.set()
            server.shutdown()
            thread.join(timeout=5)


def verify(server_binary, watchdog, handler):
    with socket.socket() as api_socket, socket.socket() as management_socket:
        api_socket.bind(('127.0.0.1', 0))
        management_socket.bind(('127.0.0.1', 0))
        api = api_socket.getsockname()[1]
        management = management_socket.getsockname()[1]
    command = [str(server_binary), '--experimental-in-memory',
               '--listen', f'127.0.0.1:{api}', '--management-listen', f'127.0.0.1:{management}']
    environment = {'PATH': os.environ['PATH']}
    with ExitStack() as stack:
        stack.enter_context(child(command, environment, management, '/actuator/health'))
        endpoint, accepted, release, dispatches = stack.enter_context(dispatch_gate())
        observer, callbacks, changed = stack.enter_context(callback_observer(api))
        executor = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        status, response = request(api, 'POST', '/v1/functions', {
            'name': 'watchdog', 'image': 'unused', 'executionMode': 'EXTERNAL',
            'endpointUrl': f'http://127.0.0.1:{endpoint}/invoke', 'concurrency': 1,
            'maxRetries': 0, 'timeoutMs': 10000,
        })
        if status != 201:
            raise AssertionError((status, response))
        invoke = '/v1/functions/watchdog:invoke'
        key = {'Idempotency-Key': 'one-shot-watchdog'}
        pending = executor.submit(request, api, 'POST', invoke, {'input': 'original'}, key)
        try:
            if not accepted.wait(3):
                raise AssertionError('The held HTTP dispatch never started')
            execution_id, = dispatches
            status_path = f'/v1/executions/{execution_id}'
            invocation = subprocess.run(
                [str(watchdog)],
                env={**environment,
                     'CALLBACK_URL': f'http://127.0.0.1:{observer}/v1/internal/executions',
                     'EXECUTION_ID': execution_id, 'EXECUTION_MODE': 'STDIO',
                     'WATCHDOG_CMD': shlex.join([sys.executable, str(handler)]),
                     'INVOCATION_PAYLOAD': json.dumps({'input': 'one-shot'}),
                     'TRACE_ID': 'watchdog-probe', 'TIMEOUT_MS': '5000'},
                capture_output=True, text=True, timeout=8)
            if invocation.returncode:
                raise RuntimeError(invocation.stdout + invocation.stderr)
            with changed:
                callback, = callbacks
            if (callback['status'] != 204 or callback['trace'] != 'watchdog-probe'
                    or callback['path'] != f'/v1/internal/executions/{execution_id}:complete'
                    or callback['body'].get('success') is not True):
                raise AssertionError(callback)
            status, received = pending.result(timeout=3)
            if (status != 200 or received['executionId'] != execution_id
                    or received['output'] != {'output': 'ONE-SHOT'}):
                raise AssertionError((status, received))
            status, response = request(api, 'POST', invoke, {'input': 'held capacity'})
            if status != 429 or dispatches != [execution_id]:
                raise AssertionError((status, response, dispatches))
            release.set()
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                status, after_drain = request(api, 'POST', invoke, {'input': 'new'})
                if status == 200:
                    break
                if status != 429:
                    raise AssertionError((status, after_drain))
                time.sleep(.025)
            else:
                raise AssertionError('The HTTP dispatch did not release its physical slot')
            if dispatches != [execution_id, after_drain['executionId']]:
                raise AssertionError(dispatches)
            status, stored = request(api, 'GET', status_path)
            if (status != 200 or stored['status'] != 'success'
                    or stored['output'] != received['output']):
                raise AssertionError((status, stored))
            if request(api, 'POST', invoke, {'input': 'do not dispatch'}, key) != (200, received):
                raise AssertionError('Replay changed the watchdog result')
            if len(dispatches) != 2 or len(callbacks) != 1:
                raise AssertionError((dispatches, callbacks))
            return {'callbackStatus': callback['status'], 'callbackCount': len(callbacks),
                    'heldCapacityStatus': 429, 'afterDrainStatus': 200, 'result': received}
        finally:
            release.set()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', type=Path, required=True)
    parser.add_argument('--watchdog', type=Path, required=True)
    parser.add_argument('--stdio-handler', type=Path, required=True,
                        help='Pinned upstream watchdog tests/fixtures/stdio_handler.py')
    args = parser.parse_args()
    print(json.dumps(verify(args.server_binary.resolve(strict=True),
                            args.watchdog.resolve(strict=True),
                            args.stdio_handler.resolve(strict=True)), indent=2))
