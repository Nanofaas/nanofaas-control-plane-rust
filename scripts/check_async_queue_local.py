#!/usr/bin/env python3
"""Independent local process checks for async ownership and D18; stdlib only."""
import argparse
import contextlib
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time


def call(port, method, path, body=None, headers=None):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    try:
        fields = {'Content-Type': 'application/json', **(headers or {})}
        connection.request(method, path, None if body is None else json.dumps(body), fields)
        response = connection.getresponse()
        raw = response.read(2 * 1024 * 1024)
        return response.status, dict(response.getheaders()), raw
    finally:
        connection.close()


def request(port, method, path, body=None, headers=None):
    status, fields, raw = call(port, method, path, body, headers)
    return status, fields, json.loads(raw) if raw else None


def metrics(port):
    status, _, raw = call(port, 'GET', '/actuator/prometheus')
    assert status == 200, status
    result = {}
    for line in raw.decode().splitlines():
        if line and not line.startswith('#'):
            name, value = line.split()[:2]
            result[name] = float(value)
    return result


def retention_gauges(port):
    """Keep the original retention report limited to the five resource gauges."""
    names = ('execution_store_size', 'execution_in_flight_records',
             'invocation_execution_reservations', 'invocation_canonical_input_bytes',
             'execution_waiters_retained')
    snapshot = metrics(port)
    return {name: snapshot[name] if math.isfinite(snapshot[name]) else None
            for name in names if name in snapshot}


def until(check, timeout=6):
    deadline = time.monotonic() + timeout
    while True:
        value = check()
        if value:
            return value
        if time.monotonic() >= deadline:
            raise AssertionError('condition did not become true before deadline')
        time.sleep(.02)


def rss(pid):
    for line in Path(f'/proc/{pid}/status').read_text().splitlines():
        if line.startswith('VmRSS:'):
            return int(line.split()[1]) * 1024
    return None


@contextlib.contextmanager
def upstream():
    release, entered = threading.Event(), threading.Event()
    count, lock = [0], threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, *_):
            pass

        def do_POST(self):
            raw = self.rfile.read(int(self.headers['Content-Length']))
            body = json.loads(raw)
            with lock:
                count[0] += 1
            entered.set()
            if not release.wait(25):
                self.close_connection = True
                return
            encoded = json.dumps({'seen': body['input']}).encode()
            try:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)
            except (BrokenPipeError, ConnectionResetError):
                pass

    fixture = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    fixture.daemon_threads = True
    thread = threading.Thread(target=fixture.serve_forever, daemon=True)
    thread.start()
    try:
        yield fixture.server_port, release, entered, count
    finally:
        release.set()
        fixture.shutdown()
        fixture.server_close()
        thread.join(timeout=3)


@contextlib.contextmanager
def server(binary, root, readers=64, ttl='10s', discard_outcome=False, extra_args=()):
    reservations = [socket.socket(), socket.socket()]
    try:
        for sock in reservations:
            sock.bind(('127.0.0.1', 0))
        api, management = [sock.getsockname()[1] for sock in reservations]
    finally:
        for sock in reservations:
            sock.close()
    env = {k: v for k, v in os.environ.items() if not k.startswith('NANOFAAS_')}
    env.update(NANOFAAS_EXECUTIONSTORE_TTL=ttl,
               NANOFAAS_EXECUTIONSTORE_SYNCTTL='50ms',
               NANOFAAS_RETRY_INITIALBACKOFF='10s',
               NANOFAAS_RETRY_MAXBACKOFF='10s')
    if discard_outcome:
        env['NANOFAAS_EXECUTIONSTORE_MAXOUTCOMEBYTES'] = '1'
    profile = () if any(arg.split('=', 1)[0] == '--metrics-profile' for arg in extra_args) else ('--metrics-profile', 'soak')
    with (root / 'server.log').open('wb') as log:
        child = subprocess.Popen([str(binary), '--experimental-in-memory',
                                  '--listen', f'127.0.0.1:{api}',
                                  '--management-listen', f'127.0.0.1:{management}',
                                  *profile,
                                  f'--nanofaas.invocation-capacity.max-input-references={readers}', *extra_args],
                                 cwd=root, env=env, stdout=log, stderr=log)
        try:
            def ready():
                if child.poll() is not None:
                    raise AssertionError((root / 'server.log').read_text())
                try:
                    return request(management, 'GET', '/actuator/health')[0] == 200
                except (OSError, http.client.HTTPException):
                    return False
            try:
                until(ready, 10)
            except Exception as error:
                detail = (root / "server.log").read_text(errors="replace")[-65536:]
                raise AssertionError(f"readiness failed: {error}; server log: {detail}") from error
            yield api, management, child.pid
        finally:
            child.terminate()
            try:
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=3)


def register(api, port, retries=0, queue=16, concurrency=1):
    status, _, body = request(api, 'POST', '/v1/functions', {
        'name': 'work', 'image': 'unused', 'executionMode': 'EXTERNAL',
        'endpointUrl': f'http://127.0.0.1:{port}/', 'concurrency': concurrency,
        'queueSize': queue, 'maxRetries': retries, 'timeoutMs': 30000,
    })
    assert status == 201, (status, body)


def enqueue(api, value, headers=None):
    status, fields, body = request(api, 'POST', '/v1/functions/work:enqueue',
                                   {'input': value}, headers)
    assert status == 202, (status, body)
    assert not any(key.lower() == 'x-execution-id' for key in fields), fields
    return body['executionId']


def terminal(api, execution_id):
    status, _, body = request(api, 'GET', '/v1/executions/' + execution_id)
    assert status == 200, (status, body)
    return body if body['status'] in ('success', 'error', 'timeout') else None


def drained(management):
    sample = metrics(management)
    names = ('invocation_execution_reservations', 'invocation_canonical_input_bytes',
             'execution_waiters_retained', 'execution_in_flight_records',
             'nanofaas_http_pool_active_connections', 'nanofaas_http_pool_pending_acquisitions')
    return sample if all(sample[name] == 0 for name in names) else None


def check_d18(binary, root):
    with upstream() as (port, release, entered, count), server(binary, root, 3) as (api, management, _):
        register(api, port, retries=4)
        execution_id = enqueue(api, {'payload': 'held input'})
        assert entered.wait(5), 'first transport did not start'
        callback = '/v1/internal/executions/' + execution_id + ':complete'
        for code in ('FIRST_ERROR', 'SECOND_ERROR'):
            status, _, body = request(api, 'POST', callback, {
                'success': False, 'error': {'code': code, 'message': code},
                'statusCode': 503,
            })
            assert status == 204, (status, body)
        result = until(lambda: terminal(api, execution_id), 2)
        assert result['error']['code'] == 'SECOND_ERROR', result
        assert result['statusCode'] == 503, result
        held = metrics(management)
        assert held['invocation_execution_reservations'] == 0, held
        assert held['invocation_canonical_input_bytes'] > 0, held
        assert held['nanofaas_http_pool_active_connections'] == 1, held
        assert held['execution_waiters_retained'] == 0, held
        release.set()
        after = until(lambda: drained(management))
        assert count[0] == 1, count
        result_after = terminal(api, execution_id)
        assert result_after and result_after['error']['code'] == 'SECOND_ERROR', result_after
        return {'case': 'd18-two-callbacks-before-drain', 'upstreamCalls': count[0],
                'held': held, 'drained': after, 'terminal': result_after}


def check_small_caps(binary, root, readers):
    with upstream() as (port, _, _, count), server(binary, root, readers) as (api, management, _):
        register(api, port)
        if readers == 1:
            for _ in range(2):
                status, _, body = request(api, 'POST', '/v1/functions/work:enqueue',
                                         {'input': 1}, {'Idempotency-Key': 'same-key'})
                assert status == 500, (status, body)
                assert body['error'] == 'INTERNAL_ERROR', body
            sample = until(lambda: drained(management))
            assert sample['idempotency_keys_held'] == 0, sample
            assert sample['execution_store_size'] == 0, sample
        else:
            execution_id = enqueue(api, 1)
            result = until(lambda: terminal(api, execution_id))
            assert result['error']['code'] == 'INPUT_CAPACITY_EXHAUSTED', result
            sample = until(lambda: drained(management))
        assert count[0] == 0, count
        return {'case': f'queued-reader-cap-{readers}', 'upstreamCalls': 0, 'drained': sample}


def check_queue(binary, root, *, extra_args=()):
    total = 16
    with upstream() as (port, release, entered, count), server(binary, root, ttl='3s', extra_args=extra_args) as (api, management, pid):
        register(api, port, queue=total)
        before = rss(pid)
        payloads = [{'sequence': i, 'payload': 'x' * 16384} for i in range(total)]
        ids = [enqueue(api, payloads[0], {'X-Timeout-Ms': 'ignored-not-an-integer'})]
        assert entered.wait(5)
        ids.extend(enqueue(api, value) for value in payloads[1:])
        held = metrics(management)
        queued_rss = rss(pid)
        assert held['invocation_execution_reservations'] == total, held
        assert held['execution_waiters_retained'] == 0, held
        assert count[0] == 1, count
        release.set()
        for execution_id, value in zip(ids, payloads):
            result = until(lambda: terminal(api, execution_id))
            assert result['status'] == 'success' and result['output'] == {'seen': value}, result
        sample = until(lambda: drained(management))
        assert count[0] == total, count
        # All outcomes remain readable beyond the 50ms compact synchronous TTL.
        time.sleep(.12)
        for execution_id in ids:
            assert terminal(api, execution_id) is not None
        until(lambda: metrics(management)['execution_store_size'] == 0, 5)
        assert request(api, 'GET', '/v1/executions/' + ids[-1])[0] == 404
        return {'case': 'bounded-queue-drain-and-readable-ttl', 'accepted': total,
                'upstreamCalls': count[0], 'held': held, 'drained': sample,
                'rssAtCheckpointsBytes': {'before': before, 'queued': queued_rss, 'afterExpiry': rss(pid)},
                'scope': 'Process checkpoints, not sampled peak RSS or an edge benchmark; build profile is established separately from artifact provenance.'}



def check_replay(binary, root, discard=False):
    with upstream() as (port, release, entered, count), server(binary, root, discard_outcome=discard) as (api, management, _):
        register(api, port)
        headers = {'Idempotency-Key': 'shared-key', 'X-Timeout-Ms': 'ignored'}
        execution_id = enqueue(api, {'original': True}, headers)
        assert entered.wait(5)
        assert enqueue(api, {'different': 'must not dispatch'}, headers) == execution_id
        status, _, body = request(api, 'POST', '/v1/internal/executions/' + execution_id + ':complete', {
            'success': True, 'output': {'chosen': 42}, 'statusCode': 500,
        })
        assert status == 204, (status, body)
        status, response_headers, replay = request(api, 'POST', '/v1/functions/work:enqueue',
                                                   {'input': 'another ignored body'}, headers)
        if discard:
            assert status == 410 and replay is None, (status, replay)
            assert {k.lower(): v for k, v in response_headers.items()}['x-execution-id'] == execution_id
        else:
            assert status == 202, (status, replay)
            assert replay['executionId'] == execution_id and replay['status'] == 'success', replay
            assert replay['statusCode'] == 500 and replay['output'] == {'chosen': 42}, replay
            assert not any(k.lower() == 'x-execution-id' for k in response_headers)
        assert count[0] == 1, count
        assert metrics(management)['execution_waiters_retained'] == 0
        release.set()
        sample = until(lambda: drained(management))
        assert count[0] == 1, count
        return {'case': 'async-gone-replay' if discard else 'async-live-and-terminal-replay',
                'replayHttpStatus': status, 'upstreamCalls': count[0], 'drained': sample}


def check_queue_full(binary, root):
    with upstream() as (port, release, entered, count), server(binary, root) as (api, management, _):
        register(api, port, queue=2)
        ids = [enqueue(api, 'physical')]
        assert entered.wait(5)
        ids.extend(enqueue(api, value) for value in ('pending-a', 'pending-b'))
        key = {'Idempotency-Key': 'refused-then-admitted'}
        status, _, body = request(api, 'POST', '/v1/functions/work:enqueue', {'input': 'refused'}, key)
        assert status == 429 and body is None, (status, body)
        held = metrics(management)
        assert held['invocation_execution_reservations'] == 3, held
        assert held['idempotency_keys_held'] == 0, held
        assert held['execution_waiters_retained'] == 0, held
        assert count[0] == 1, count
        release.set()
        for execution_id in ids:
            assert until(lambda: terminal(api, execution_id))['status'] == 'success'
        until(lambda: drained(management))
        retry_id = enqueue(api, 'admitted-after-capacity-returns', key)
        result = until(lambda: terminal(api, retry_id))
        assert result['output'] == {'seen': 'admitted-after-capacity-returns'}, result
        after = until(lambda: drained(management))
        assert count[0] == 4, count
        return {'case': 'function-queue-full-rolls-back-key-and-reservations',
                'refusedHttpStatus': status, 'upstreamCalls': count[0], 'held': held, 'drained': after}


def check_retry_capacity(binary, root):
    with upstream() as (port, release, entered, count), server(
        binary, root, extra_args=('--retry-max-outstanding=1',)
    ) as (api, management, _):
        register(api, port, retries=4, concurrency=2)
        ids = [enqueue(api, value) for value in ('first', 'second')]
        until(lambda: count[0] == 2)
        for execution_id in ids:
            status, _, body = request(api, 'POST', '/v1/internal/executions/' + execution_id + ':complete', {
                'success': False, 'error': {'code': 'RETRY_ME', 'message': 'retry'}, 'statusCode': 503,
            })
            assert status == 204, (status, body)
        for execution_id in ids:
            status, _, body = request(api, 'GET', '/v1/executions/' + execution_id)
            assert status == 200 and body['status'] == 'queued', (status, body)
        held = metrics(management)
        assert held['invocation_execution_reservations'] == 2, held
        # Complete queued attempts before their deliberately long backoff elapses.
        for execution_id in ids:
            status, _, body = request(api, 'POST', '/v1/internal/executions/' + execution_id + ':complete', {
                'success': True, 'output': 'callback-result',
            })
            assert status == 204, (status, body)
        release.set()
        after = until(lambda: drained(management))
        assert count[0] == 2, count
        for execution_id in ids:
            assert terminal(api, execution_id)['output'] == 'callback-result'
        return {'case': 'queued-retries-do-not-use-direct-executor-cap',
                'directRetryCap': 1, 'simultaneouslyQueuedRetries': 2,
                'upstreamCalls': count[0], 'held': held, 'drained': after}


def check_terminal_removes_pending(binary, root):
    with upstream() as (port, release, entered, count), server(binary, root, readers=4) as (api, management, _):
        register(api, port, retries=4, queue=1)
        execution_id = enqueue(api, 'old-physical')
        assert entered.wait(5)
        callback = '/v1/internal/executions/' + execution_id + ':complete'
        status, _, body = request(api, 'POST', callback, {
            'success': False, 'error': {'code': 'RETRY_ME', 'message': 'retry'}, 'statusCode': 503,
        })
        assert status == 204, (status, body)
        status, _, body = request(api, 'GET', '/v1/executions/' + execution_id)
        assert status == 200 and body['status'] == 'queued', (status, body)
        status, _, body = request(api, 'POST', callback, {'success': True, 'output': 'chosen-result'})
        assert status == 204, (status, body)
        # Terminal selection must remove the old retry ticket before the old
        # transport drains; otherwise it still consumes this one-slot queue.
        new_id = enqueue(api, 'new-pending')
        held = metrics(management)
        assert held['invocation_execution_reservations'] == 1, held
        assert held['nanofaas_http_pool_active_connections'] == 1, held
        assert count[0] == 1, count
        release.set()
        assert until(lambda: terminal(api, new_id))['output'] == {'seen': 'new-pending'}
        after = until(lambda: drained(management))
        assert terminal(api, execution_id)['output'] == 'chosen-result'
        assert count[0] == 2, count
        return {'case': 'terminal-reclaims-queue-before-old-transport-drains',
                'upstreamCalls': count[0], 'held': held, 'drained': after}


def check_profile_retry_refusal(binary, root, profile):
    with upstream() as (port, release, entered, count), server(
        binary, root, extra_args=(f'--nanofaas.admission.profile={profile}',)
    ) as (api, management, _):
        register(api, port, retries=4)
        status, _, body = request(api, 'POST', '/v1/functions/work:invoke',
                                 {'input': 'retained-until-drain'},
                                 {'Idempotency-Key': 'profile-retry', 'X-Timeout-Ms': '20'})
        assert status == 408, (status, body)
        execution_id = body['executionId']
        assert entered.wait(5), 'initial direct transport did not start'
        status, _, body = request(api, 'POST',
                                 '/v1/internal/executions/' + execution_id + ':complete', {
            'success': False, 'error': {'code': 'PROFILE_FAILURE', 'message': profile},
            'statusCode': 503,
        })
        assert status == 204, (status, body)
        # Retry backoff is 10s: refusal must settle immediately, independently
        # of the old transport and without scheduling a second physical call.
        result = until(lambda: terminal(api, execution_id), 2)
        assert result['error']['code'] == 'PROFILE_FAILURE', result
        assert result['statusCode'] == 503, result
        held = metrics(management)
        assert held['invocation_execution_reservations'] == 0, held
        assert held['invocation_canonical_input_bytes'] > 0, held
        assert held['nanofaas_http_pool_active_connections'] == 1, held
        release.set()
        after = until(lambda: drained(management))
        assert count[0] == 1, count
        result = terminal(api, execution_id)
        assert result['error']['code'] == 'PROFILE_FAILURE', result
        return {'case': 'profile-retry-refusal', 'profile': profile,
                'upstreamCalls': count[0], 'held': held, 'drained': after}


def check_cli(binary, root, cli):
    with upstream() as (port, release, entered, count), server(binary, root) as (api, management, _):
        register(api, port)
        env = {k: v for k, v in os.environ.items() if not k.startswith('NANOFAAS_')}
        env['HOME'] = str(root)
        fake_bin = root / 'fake-bin'
        fake_bin.mkdir()
        docker = fake_bin / 'docker'
        docker.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$NANOFAAS_TEST_DOCKER_LOG"\n')
        docker.chmod(0o700)
        docker_log = root / 'docker-args.txt'
        env['NANOFAAS_TEST_DOCKER_LOG'] = str(docker_log)
        env['PATH'] = str(fake_bin)

        def run(*args, data=None):
            output = subprocess.run([str(cli), '--endpoint', f'http://127.0.0.1:{api}', *args],
                                    input=data, capture_output=True, text=True, timeout=10,
                                    cwd=root, env=env)
            assert output.returncode == 0, output.stderr
            return output.stdout

        status, _, contract = call(api, 'GET', '/openapi.yaml')
        assert status == 200 and run('control-plane', 'contract').encode() == contract
        info = json.loads(run('control-plane', 'info'))
        assert info['capabilities']['asyncInvocation']
        status, _, metadata = request(api, 'GET', '/modules/build-metadata')
        assert status in (200, 404), (status, metadata)
        assert info['capabilities']['buildMetadata'] == (status == 200), info
        assert info['metadata'] == (metadata if status == 200 else None), info

        patch = root / 'function.json'
        patch.write_text(json.dumps({
            'name': 'work', 'image': 'unused', 'executionMode': 'EXTERNAL',
            'timeoutMs': 40000,
            'x-cli': {'build': {'context': '.', 'push': False}},
        }))
        assert run('deploy', '-f', str(patch)) == ''
        assert docker_log.read_text().splitlines()[:5] == ['buildx', 'build', '--load', '--tag', 'unused']
        assert json.loads(run('fn', 'get', 'work'))['timeoutMs'] == 40000
        assert run('fn', 'apply', '-f', str(patch)) == ''

        args = ('enqueue', 'work', '-d', '@-', '--idempotency-key', 'enqueue-from-cli')
        first = json.loads(run(*args, data='{"job":42}'))
        assert first['status'] == 'queued', first
        assert entered.wait(5)
        second = json.loads(run(*args, data='{"job":42}'))
        execution_id = first['executionId']
        assert second['executionId'] == execution_id, (first, second)
        release.set()
        watch = run('exec', 'get', execution_id, '--watch', '--interval', 'PT0.01S', '--timeout', 'PT5S')
        completed = json.loads(watch.splitlines()[-1])
        assert completed['status'] == 'success' and completed['output'] == {'seen': {'job': 42}}, completed
        until(lambda: drained(management))
        assert count[0] == 1, count
        (root / 'contract-input.json').write_text('{"job":43}')
        (root / 'case.json').write_text(json.dumps({
            'input': '@contract-input.json', 'expected': {'seen': {'job': 43}},
        }))
        assert run('fn', 'test', 'work', '--payloads', 'case.json').endswith('1 passed, 0 failed\n')
        until(lambda: drained(management))
        assert count[0] == 2, count
        return {'case': 'cli-deploy-enqueue-and-get', 'status': completed['status'],
                'upstreamCalls': 1, 'contractCasesPassed': 1,
                'buildMetadata': info['capabilities']['buildMetadata']}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--case', choices=['all', 'queue', 'd18', 'cap1', 'cap2', 'replay', 'gone', 'full', 'retry-cap', 'terminal-removal', 'direct-retry', 'sync-profile-retry', 'cli'], default='all')
    parser.add_argument('--cli', type=Path, help='nanofaas binary for the CLI process check')
    args = parser.parse_args()
    if args.case == 'cli' and args.cli is None:
        parser.error('--case cli requires --cli')
    binary = args.binary.resolve(strict=True)
    print(json.dumps({'binary': str(binary), 'sha256': hashlib.sha256(binary.read_bytes()).hexdigest()}), flush=True)
    checks = {'queue': check_queue, 'd18': check_d18,
              'cap1': lambda b, p: check_small_caps(b, p, 1),
              'cap2': lambda b, p: check_small_caps(b, p, 2),
              'replay': check_replay, 'gone': lambda b, p: check_replay(b, p, True),
              'full': check_queue_full, 'retry-cap': check_retry_capacity,
              'terminal-removal': check_terminal_removes_pending,
              'direct-retry': lambda b, p: check_profile_retry_refusal(b, p, 'DIRECT'),
              'sync-profile-retry': lambda b, p: check_profile_retry_refusal(b, p, 'SYNC_QUEUE')}
    if args.cli is not None:
        cli = args.cli.resolve(strict=True)
        checks['cli'] = lambda b, p: check_cli(b, p, cli)
    selected = list(checks) if args.case == 'all' else [args.case]
    for name in selected:
        with tempfile.TemporaryDirectory(prefix='nanofaas-async-root-') as temporary:
            print(json.dumps(checks[name](binary, Path(temporary))), flush=True)
    print(json.dumps({'passed': len(selected)}))
