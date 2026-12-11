"""Shared loopback assertions for original NanoFaaS SDK process tests."""
from contextlib import ExitStack, contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time


def request(port, method, path, body=None, headers=None):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    try:
        connection.request(method, path, body if body is None or isinstance(body, bytes) else json.dumps(body),
                           {'Content-Type': 'application/json', **(headers or {})})
        response = connection.getresponse()
        payload = response.read(1024 * 1024)
        return response.status, json.loads(payload) if payload else None
    finally:
        connection.close()


@contextmanager
def child(command, environment, port, health, *, readiness_timeout=10):
    with tempfile.TemporaryFile() as logs:
        process = subprocess.Popen(command, env=environment, stdout=logs, stderr=logs)
        try:
            deadline = time.monotonic() + readiness_timeout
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
                    logs.seek(0)
                    raise TimeoutError(f'Readiness failed for {command[0]}\n{logs.read().decode()}')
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


@contextmanager
def callback_observer(api_port, *, forward=True, record_limit=32):
    """Record callbacks, forwarding them to the control plane in legacy mode."""
    records = []
    changed = threading.Condition()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            if not forward:
                with changed:
                    if len(records) < record_limit:
                        records.append({'path': self.path})
                    changed.notify_all()
                self.send_response(204)
                self.end_headers()
                return
            self.connection.settimeout(5)
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 1024 * 1024:
                self.send_error(413)
                return
            body = self.rfile.read(length)
            upstream = http.client.HTTPConnection('127.0.0.1', api_port, timeout=5)
            try:
                upstream.request('POST', self.path, body, {
                    'Content-Type': 'application/json',
                    **{name: self.headers[name] for name in ('X-Dispatch-Attempt', 'X-Trace-Id')
                       if name in self.headers},
                })
                response = upstream.getresponse()
                status = response.status
                response.read(1024 * 1024)
            except (OSError, http.client.HTTPException):
                status = 502
            finally:
                upstream.close()
            with changed:
                if len(records) < record_limit:
                    records.append({
                        'path': self.path, 'status': status, 'body': json.loads(body),
                        'attempt': self.headers.get('X-Dispatch-Attempt'),
                        'trace': self.headers.get('X-Trace-Id'),
                    })
                changed.notify_all()
            self.send_response(status)
            self.send_header('Content-Length', '0')
            self.end_headers()

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_port, records, changed
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    if not forward and records:
        raise AssertionError(('unexpected warm SDK callbacks during shutdown', records))


@contextmanager
def retry_proxy(function_port, *, retries=True, sdk_headers=None, record_limit=32):
    """Record dispatches and forward them to the SDK, with optional retry injection."""
    records = []
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            self.connection.settimeout(5)
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 1024 * 1024:
                self.send_error(413)
                return
            body = self.rfile.read(length)
            execution = self.headers.get('X-Execution-Id')
            with lock:
                if len(records) >= record_limit:
                    self.send_error(503)
                    return
                first = not any(item['executionId'] == execution for item in records)
                records.append({
                    'executionId': execution, 'attempt': self.headers.get('X-Dispatch-Attempt'),
                    'trace': self.headers.get('X-Trace-Id'), 'body': body,
                })
            if first and retries:
                status = 503
                response_body = b'{"error":{"code":"RUNTIME_STOPPING","message":"retry probe"}}'
                response_headers = [('Content-Type', 'application/json'), ('Retry-After', '0')]
            else:
                upstream = http.client.HTTPConnection('127.0.0.1', function_port, timeout=5)
                try:
                    headers = {name: value for name, value in self.headers.items()
                               if name.lower() not in ('host', 'connection', 'content-length')}
                    upstream.request('POST', self.path, body, {**headers, **(sdk_headers or {})})
                    response = upstream.getresponse()
                    status = response.status
                    response_body = response.read(1024 * 1024 + 1)
                    if len(response_body) > 1024 * 1024:
                        raise OSError('SDK response exceeded probe limit')
                    response_headers = [
                        (name, value) for name, value in response.getheaders()
                        if name.lower() not in ('connection', 'content-length', 'transfer-encoding')
                    ]
                except (OSError, http.client.HTTPException):
                    status, response_body, response_headers = 502, b'proxy failure', []
                finally:
                    upstream.close()
            self.send_response(status)
            for name, value in response_headers:
                self.send_header(name, value)
            self.send_header('Content-Length', str(len(response_body)))
            self.end_headers()
            self.wfile.write(response_body)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_port, records, lock
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def verify_sdk(server_binary, sdk_name, function_process, *, callbacks=False, **options):
    if callbacks:
        return verify_process(server_binary, sdk_name, function_process,
                              callbacks=True, **options)
    return {
        inputs: verify_process(server_binary, sdk_name, function_process,
                               warm_callback_inputs=inputs, **options)
        for inputs in ('none', 'header', 'environment', 'both')
    }


def verify_invalid_json(port, handler_starts, headers):
    for identity in ({}, {'X-Execution-Id': 'malformed-sdk-probe'}):
        status, response = request(port, 'POST', '/invoke', b'{', {**headers, **identity})
        if (status != 400 or response['error']['code'] != 'INVALID_JSON'
                or not response['error']['message'].strip() or handler_starts.exists()):
            raise AssertionError(('invalid SDK input', status, response, handler_starts.exists()))


def verify_process(server_binary, sdk_name, function_process, *, callbacks=False,
                   retries=False, idempotency=False, verifies_metadata=False,
                   binary_envelope=False, warm_callback_inputs=None):
    if idempotency and not retries:
        raise ValueError("idempotency probe requires retries to count physical dispatches")
    function_name = f'{sdk_name}-sdk-probe'
    invoke_path = f'/v1/functions/{function_name}:invoke'
    trace = f'{sdk_name}-sdk-trace'
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(3)]
        for item in sockets:
            item.bind(('127.0.0.1', 0))
        api, management, function = [item.getsockname()[1] for item in sockets]
    environment = {
        key: value for key, value in os.environ.items()
        if not key.startswith('NANOFAAS_') and key not in
        ('CALLBACK_URL', 'EXECUTION_ID', 'TRACE_ID', 'FUNCTION_HANDLER', 'HANDLER_MODULE',
         'FUNCTION_NAME', 'PYTHONPATH', 'PYTHONHOME', 'PYTHONPYCACHEPREFIX',
         'NODE_OPTIONS', 'NODE_PATH', 'SDK_PROBE_HANDLER_STARTS')
        and key.lower() not in ('http_proxy', 'https_proxy', 'all_proxy', 'no_proxy')
    }
    function_command, function_variables = function_process(function)
    function_environment = {**environment, **function_variables}
    warm = warm_callback_inputs is not None
    with ExitStack() as stack:
        callback_headers = {}
        if callbacks or warm:
            callback_port, callback_records, callback_changed = stack.enter_context(
                callback_observer(api, forward=callbacks))
            callback_url = f'http://127.0.0.1:{callback_port}/v1/internal/executions'
            if callbacks or warm_callback_inputs in ('environment', 'both'):
                function_environment['CALLBACK_URL'] = callback_url
            if warm_callback_inputs in ('header', 'both'):
                callback_headers['X-Callback-Url'] = callback_url
        if warm:
            scratch = stack.enter_context(tempfile.TemporaryDirectory())
            handler_starts = Path(scratch) / 'handler-starts'
            function_environment['SDK_PROBE_HANDLER_STARTS'] = str(handler_starts)
        stack.enter_context(child(function_command, function_environment, function, '/health'))
        if warm:
            verify_invalid_json(function, handler_starts, callback_headers)
        stack.enter_context(child(
            [str(server_binary), '--experimental-in-memory', '--listen', f'127.0.0.1:{api}',
             '--management-listen', f'127.0.0.1:{management}'],
            environment, management, '/actuator/health'))
        endpoint_port = function
        if retries or warm:
            endpoint_port, dispatch_records, dispatch_lock = stack.enter_context(
                retry_proxy(function, retries=retries, sdk_headers=callback_headers))
        status, response = request(api, 'POST', '/v1/functions', {
            'name': function_name, 'image': 'unused', 'executionMode': 'EXTERNAL',
            'maxRetries': int(retries), 'endpointUrl': f'http://127.0.0.1:{endpoint_port}/invoke'})
        if status != 201:
            raise AssertionError((status, response))
        results = []
        cases = (200, 404, 500, 201) if binary_envelope else (200, 404, 500)
        for selected_status in cases:
            binary = selected_status == 201
            input_value = {'status': selected_status, 'MixedCase': 'kept'}
            status, response = request(api, 'POST', invoke_path, {
                'input': input_value, 'metadata': {'source': 'SDK unchanged'},
                'headers': {'x-check': 'forged', 'x-execution-id': 'forged'}},
                {'X-Check': 'transport', 'X-Trace-Id': trace,
                 **({'Idempotency-Key': f'{sdk_name}-sdk-{selected_status}'} if idempotency else {})})
            if status != selected_status or response['status'] != 'success':
                raise AssertionError((status, response))
            output = response['output']
            if binary:
                if (output != 'AP+A' or response.get('encoding') != 'base64'
                        or response.get('statusCode') != selected_status
                        or response['headers'].get('content-type') != 'application/octet-stream'):
                    raise AssertionError(('binary result', response))
            else:
                for key, expected in (
                    ('input', input_value), ('executionId', response['executionId']),
                    ('traceId', trace),
                ):
                    if output.get(key) != expected:
                        raise AssertionError(output)
                if verifies_metadata and output.get('metadata') != {'source': 'SDK unchanged'}:
                    raise AssertionError(output)
                if output['headers'].get('x-check') != 'transport' or 'x-execution-id' in output['headers']:
                    raise AssertionError(output['headers'])
            if response['headers'].get('etag') != 'SDK-Unchanged' or any(
                key != key.lower() for key in response['headers']
            ):
                raise AssertionError(response['headers'])
            status, stored = request(api, 'GET', f"/v1/executions/{response['executionId']}")
            if status != 200 or stored['status'] != 'success':
                raise AssertionError((status, stored))
            result = {'functionStatus': selected_status, 'terminalStatus': stored['status']}
            if retries or warm:
                with dispatch_lock:
                    attempts = [item for item in dispatch_records
                                if item['executionId'] == response['executionId']]
                expected_attempts = ['1', '2'] if retries else ['1']
                if ([item['attempt'] for item in attempts] != expected_attempts
                        or any(item['trace'] != trace for item in attempts)
                        or attempts[0]['body'] != attempts[-1]['body']):
                    raise AssertionError(attempts)
                result['physicalDispatches'] = len(attempts)
            if callbacks:
                path = f"/v1/internal/executions/{response['executionId']}:complete"
                with callback_changed:
                    if not callback_changed.wait_for(
                        lambda: any(record['path'] == path for record in callback_records), timeout=5
                    ):
                        raise AssertionError(f'No actual SDK callback received for {path}')
                    record = next(record for record in callback_records if record['path'] == path)
                if (record['status'] != 204 or record['attempt'] != ('2' if retries else '1')
                        or record['trace'] != trace
                        or record['body'].get('success') is not True
                        or record['body'].get('output') != output
                        or record['body'].get('statusCode') != selected_status):
                    raise AssertionError(record)
                if binary:
                    headers = {key.lower(): value for key, value in record['body']['headers'].items()}
                    if (record['body'].get('encoding') != 'base64'
                            or headers.get('content-type') != 'application/octet-stream'):
                        raise AssertionError(('binary callback', record))
                    result['encoding'] = 'base64'
                result['callbackStatus'] = record['status']
                result['dispatchAttempt'] = record['attempt']
            if idempotency:
                for field in ('output', 'error', 'statusCode', 'headers', 'encoding'):
                    if stored.get(field) != response.get(field):
                        raise AssertionError(('keyed status lost result data', field, stored))
                with dispatch_lock:
                    before_dispatches = len(dispatch_records)
                replay_status, replay = request(
                    api, 'POST', invoke_path,
                    {'input': {'status': 201, 'replacement': 'must not execute'}},
                    {'Idempotency-Key': f'{sdk_name}-sdk-{selected_status}'})
                if replay_status != selected_status or replay != response:
                    raise AssertionError(('keyed replay changed the original answer', replay_status, replay))
                with dispatch_lock:
                    if len(dispatch_records) != before_dispatches:
                        raise AssertionError('keyed replay performed another physical dispatch')
                result['keyedReplayStatus'] = replay_status
                result['replayDispatched'] = False
            results.append(result)
        if warm:
            observed_starts = handler_starts.read_bytes()
            if observed_starts != b'+' * len(cases):
                raise AssertionError(('SDK handler starts', len(cases), observed_starts))
            # The process remains alive while the observer waits for any queued POST.
            with callback_changed:
                if callback_changed.wait_for(lambda: bool(callback_records), timeout=1):
                    raise AssertionError(('unexpected warm SDK callbacks', callback_records))
            return {'invalidJsonStatus': 400, 'handlerStarts': len(observed_starts),
                    'callbackPosts': len(callback_records), 'invocations': results}
        return results
