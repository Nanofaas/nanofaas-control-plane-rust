#!/usr/bin/env python3
"""Check real control-plane dispatch to an unchanged Rust SDK function.

Build tests/fixtures/sdk_function.rs against the existing SDK separately, then
supply both binary paths. No files in the SDK checkout are written.
"""
import argparse
from contextlib import contextmanager, ExitStack
import http.client
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time


def request(port, method, path, body=None, headers=None):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    try:
        connection.request(method, path, None if body is None else json.dumps(body),
                           {'Content-Type': 'application/json', **(headers or {})})
        response = connection.getresponse()
        payload = response.read(1024 * 1024)
        return response.status, json.loads(payload) if payload else None
    finally:
        connection.close()


@contextmanager
def child(command, environment, port, health):
    with tempfile.TemporaryFile() as logs:
        process = subprocess.Popen(command, env=environment, stdout=logs, stderr=logs)
        try:
            deadline = time.monotonic() + 10
            while True:
                if process.poll() is not None:
                    logs.seek(0)
                    raise RuntimeError(logs.read().decode())
                try:
                    if request(port, 'GET', health)[0] == 200:
                        break
                except (OSError, http.client.HTTPException):
                    pass
                if time.monotonic() >= deadline:
                    raise TimeoutError(f'Readiness failed for {command[0]}')
                time.sleep(.02)
            yield process
        finally:
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)


def verify(server_binary, function_binary):
    with ExitStack() as stack:
        reservations = [stack.enter_context(socket.socket()) for _ in range(3)]
        for reservation in reservations:
            reservation.bind(('127.0.0.1', 0))
        api, management, function = [item.getsockname()[1] for item in reservations]
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith('NANOFAAS_') and key not in
                   ('CALLBACK_URL', 'EXECUTION_ID', 'TRACE_ID', 'FUNCTION_HANDLER')
                   and key.lower() not in ('http_proxy', 'https_proxy', 'all_proxy', 'no_proxy')}
    with ExitStack() as processes:
        processes.enter_context(child([str(function_binary)], {**environment, 'PORT': str(function)},
                                      function, '/health'))
        processes.enter_context(child([str(server_binary), '--experimental-in-memory',
                                       '--listen', f'127.0.0.1:{api}', '--management-listen',
                                       f'127.0.0.1:{management}'], environment, management,
                                      '/actuator/health'))
        status, response = request(api, 'POST', '/v1/functions', {
            'name': 'sdk-probe', 'image': 'unused', 'executionMode': 'EXTERNAL',
            'maxRetries': 0, 'endpointUrl': f'http://127.0.0.1:{function}/invoke'})
        if status != 201:
            raise AssertionError((status, response))
        results = []
        for expected_status in (200, 404, 500):
            input_value = {'status': expected_status, 'MixedCase': 'kept'}
            status, response = request(api, 'POST', '/v1/functions/sdk-probe:invoke', {
                'input': input_value, 'metadata': {'source': 'SDK unchanged'},
                'headers': {'x-check': 'forged', 'x-execution-id': 'forged'}},
                {'X-Check': 'transport', 'X-Trace-Id': 'sdk-trace'})
            if status != expected_status or response['status'] != 'success':
                raise AssertionError((status, response))
            output = response['output']
            expected = {'input': input_value, 'executionId': response['executionId'],
                        'traceId': 'sdk-trace', 'metadata': {'source': 'SDK unchanged'}}
            if any(output.get(key) != value for key, value in expected.items()):
                raise AssertionError(output)
            if output['headers'].get('x-check') != 'transport' or 'x-execution-id' in output['headers']:
                raise AssertionError(output['headers'])
            if response['headers'].get('etag') != 'SDK-Unchanged' or any(
                    name != name.lower() for name in response['headers']):
                raise AssertionError(response['headers'])
            status, stored = request(api, 'GET', f"/v1/executions/{response['executionId']}")
            if status != 200 or stored['status'] != 'success':
                raise AssertionError((status, stored))
            results.append({'functionStatus': expected_status, 'terminalStatus': stored['status']})
        return results


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', type=Path, required=True)
    parser.add_argument('--function-binary', type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(verify(args.server_binary.resolve(strict=True),
                            args.function_binary.resolve(strict=True)), indent=2))
