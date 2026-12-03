#!/usr/bin/env python3
"""Independent Task5 local-process contracts; final module acceptance is pending.
Candidate observations and additional independently reproduced component failures
are documented in docs/reviews/2026-12-03-sync-queue-root-review.md and
.local/m3-sync-gateway-preliminary-review.md. Preserve these expectations.
"""
import argparse
import contextlib
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import tempfile
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from check_async_queue_local import upstream, server, register, request, metrics, until, drained, terminal

def headers(fields):
    return {k.lower(): v for k, v in fields.items()}

def invoke(api, key, timeout=20):
    return request(api, 'POST', '/v1/functions/work:invoke', {'input': key},
                   {'Idempotency-Key': key, 'X-Timeout-Ms': str(timeout)})

def held_id(api, key):
    status, fields, body = invoke(api, key)
    assert status == 408, (status, fields, body)
    return headers(fields)['x-execution-id']

def refusal(answer, reason, retry='2'):
    status, fields, body = answer
    fields = headers(fields)
    assert status == 429 and body is None, answer
    assert fields.get('retry-after') == retry, fields
    assert fields.get('x-queue-reject-reason') == reason, fields
    assert 'x-execution-id' not in fields, fields

def start_args(*extra):
    return ('--nanofaas.admission.profile=SYNC_QUEUE', *extra)

def depth(binary, root):
    with upstream() as (port, release, entered, count), server(binary, root, extra_args=start_args(
        '--sync-queue.admission-enabled=false', '--sync-queue.max-depth=1',
        '--sync-queue.max-queue-wait=4s')) as (api, management, _):
        register(api, port)
        first = held_id(api, 'first')
        assert entered.wait(3)
        second = held_id(api, 'second')
        refusal(invoke(api, 'third'), 'depth')
        # Async capability defaults false with explicit SYNC_QUEUE, even with both modules.
        assert request(api, 'POST', '/v1/functions/work:enqueue', {'input': 4})[0] == 501
        assert count[0] == 1
        release.set()
        for execution in (first, second):
            assert until(lambda: terminal(api, execution))['status'] == 'success'
        until(lambda: drained(management))
        assert count[0] == 2
        # A refused idempotency key is reusable, not a held/settled claim.
        assert invoke(api, 'third', 2000)[0] == 200
        return {'case': 'depth-and-refused-key-reuse', 'upstreamCalls': count[0]}

def estimate(binary, root):
    with upstream() as (port, release, entered, count), server(binary, root, extra_args=start_args(
        '--sync-queue.max-queue-wait=4s')) as (api, management, _):
        register(api, port)
        first = held_id(api, 'first')
        assert entered.wait(3)
        second = held_id(api, 'second')
        refusal(invoke(api, 'third'), 'est_wait')
        release.set()
        for execution in (first, second):
            assert until(lambda: terminal(api, execution))['status'] == 'success'
        until(lambda: drained(management))
        return {'case': 'estimated-wait-refusal', 'upstreamCalls': count[0]}

def expiry(binary, root):
    with upstream() as (port, release, entered, count), server(binary, root, extra_args=start_args(
        '--sync-queue.admission-enabled=false', '--sync-queue.max-queue-wait=400ms',
        '--sync-queue.retry-after-seconds=7')) as (api, management, _):
        register(api, port)
        first = held_id(api, 'first')
        assert entered.wait(3)
        second = held_id(api, 'second')
        refusal(invoke(api, 'second', 2000), 'timeout', '7')
        canonical = terminal(api, second)
        assert canonical['status'] == 'timeout', canonical
        assert canonical['error']['code'] == 'QUEUE_TIMEOUT', canonical
        status, _, replay = invoke(api, 'second', 2000)
        assert status == 200 and replay['status'] == 'timeout', (status, replay)
        for key in ('error', 'output', 'headers'):
            assert replay.get(key) is None, replay
        assert count[0] == 1
        release.set()
        assert until(lambda: terminal(api, first))['status'] == 'success'
        until(lambda: drained(management))
        return {'case': 'expiry-live-429-archive-200-get-timeout', 'upstreamCalls': count[0]}

def async_refusal(binary, root):
    with upstream() as (port, release, entered, count), server(binary, root, extra_args=start_args(
        '--nanofaas.invocation.async-enabled=true', '--sync-queue.max-estimated-wait=0')) as (api, management, _):
        register(api, port)
        refusal(invoke(api, 'sync'), 'est_wait')
        status, fields, body = request(api, 'POST', '/v1/functions/work:enqueue', {'input': 'async'})
        fields = headers(fields)
        assert status == 429 and body is None, (status, fields, body)
        assert 'retry-after' not in fields and 'x-queue-reject-reason' not in fields, fields
        assert count[0] == 0
        until(lambda: drained(management))
        return {'case': 'door-specific-refusal-headers', 'upstreamCalls': 0}


@contextlib.contextmanager
def retry_upstream():
    count, lock = [0], threading.Lock()
    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def log_message(self, *_):
            pass
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            with lock:
                count[0] += 1
                attempt = count[0]
            payload = json.dumps({'temporary': True} if attempt == 1 else {'seen': body['input']}).encode()
            self.send_response(503 if attempt == 1 else 200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
    fixture = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    fixture.daemon_threads = True
    thread = threading.Thread(target=fixture.serve_forever, daemon=True)
    thread.start()
    try:
        yield fixture.server_port, count
    finally:
        fixture.shutdown()
        fixture.server_close()
        thread.join(timeout=3)
        assert not thread.is_alive(), 'upstream server thread did not stop'


def disabled_direct_retry(binary, root, readers=64):
    with retry_upstream() as (port, count), server(binary, root, readers=readers, extra_args=start_args(
        '--sync-queue.enabled=false',
        '--nanofaas.retry.initial-backoff=10ms', '--nanofaas.retry.max-backoff=10ms')) as (api, management, _):
        register(api, port, retries=1)
        status, _, answer = invoke(api, 'disabled-direct-then-queue', 2000)
        assert status == 200, (status, answer)
        if readers == 2:
            assert answer['error']['code'] == 'INPUT_CAPACITY_EXHAUSTED', answer
            assert count[0] == 1, count
        else:
            assert answer['output'] == {'seen': 'disabled-direct-then-queue'}, answer
            assert count[0] == 2, count
        sample = until(lambda: drained(management))
        assert sample['sync_queue_admitted_total{function="work"}'] == 1, sample
        assert sample['function_admitted_total{function="work",path="sync"}'] == 1, sample
        return {'case': f'disabled-direct-queued-retry-readers-{readers}', 'upstreamCalls': count[0]}


def async_depth(binary, root):
    with upstream() as (port, release, entered, count), server(binary, root, extra_args=start_args(
        '--nanofaas.invocation.async-enabled=true', '--sync-queue.admission-enabled=false',
        '--sync-queue.max-depth=1', '--sync-queue.max-queue-wait=4s')) as (api, management, _):
        register(api, port)
        status, _, first = request(api, 'POST', '/v1/functions/work:enqueue', {'input': 'first'})
        assert status == 202, (status, first)
        assert entered.wait(3)
        status, _, second = request(api, 'POST', '/v1/functions/work:enqueue', {'input': 'second'})
        assert status == 202, (status, second)
        status, fields, body = request(api, 'POST', '/v1/functions/work:enqueue', {'input': 'third'})
        fields = headers(fields)
        assert status == 429 and body is None, (status, fields, body)
        assert 'retry-after' not in fields and 'x-queue-reject-reason' not in fields, fields
        sample = metrics(management)
        assert sample['sync_queue_admitted_total{function="work"}'] == 2, sample
        assert sample['sync_queue_rejected_total{function="work"}'] == 1, sample
        assert sample['sync_queue_rejected_by_reason_total{function="work",reason="depth"}'] == 1, sample
        assert sample['function_refused_total{function="work",path="async"}'] == 1, sample
        release.set()
        for execution in (first['executionId'], second['executionId']):
            assert until(lambda: terminal(api, execution))['status'] == 'success'
        until(lambda: drained(management))
        assert count[0] == 2
        return {'case': 'async-depth-gateway-counters-without-sync-headers', 'upstreamCalls': count[0]}

def deadline_overflow(binary, root, admission_enabled=False):
    with upstream() as (port, release, entered, count), server(binary, root, extra_args=start_args(
        '--nanofaas.invocation.async-enabled=true',
        '--sync-queue.admission-enabled=' + str(admission_enabled).lower(),
        '--sync-queue.max-estimated-wait=0',
        '--sync-queue.max-queue-wait=9223372036854775807s')) as (api, management, _):
        register(api, port)
        for path in ('invoke', 'enqueue'):
            answer = request(api, 'POST', '/v1/functions/work:' + path, {'input': 1},
                             {'Idempotency-Key': 'overflow-' + path})
            assert answer[0] == 500, answer
            until(lambda: drained(management))
        sample = metrics(management)
        for path in ('sync', 'async'):
            key = 'function_refused_total{function="work",path="' + path + '"}'
            assert sample[key] == 0, (key, sample[key])
        assert sample['sync_queue_rejected_total{function="work"}'] == 0, sample
        assert sample['sync_queue_admitted_total{function="work"}'] == 0, sample
        assert count[0] == 0
        return {'case': 'deadline-overflow-before-admission' if admission_enabled else 'deadline-overflow-not-policy-refusal', 'upstreamCalls': 0}

def async_timeout_replay(binary, root):
    with upstream() as (port, release, entered, count), server(binary, root, extra_args=start_args(
        '--nanofaas.invocation.async-enabled=true', '--sync-queue.admission-enabled=false',
        '--sync-queue.max-queue-wait=0')) as (api, management, _):
        register(api, port)
        status, fields, first = request(api, 'POST', '/v1/functions/work:enqueue', {'input': 1},
                                        {'Idempotency-Key': 'async-expiry'})
        assert status == 202 and 'x-execution-id' not in headers(fields), (status, fields, first)
        execution = first['executionId']
        outcome = until(lambda: terminal(api, execution))
        assert outcome['status'] == 'timeout' and outcome['error']['code'] == 'QUEUE_TIMEOUT', outcome
        status, fields, replay = request(api, 'POST', '/v1/functions/work:enqueue', {'input': 1},
                                         {'Idempotency-Key': 'async-expiry'})
        assert status == 202 and 'x-execution-id' not in headers(fields), (status, fields, replay)
        assert replay['executionId'] == execution and replay['status'] == 'timeout', replay
        assert all(replay[field] is None for field in ('error', 'output', 'headers')), replay
        until(lambda: drained(management))
        assert count[0] == 0
        return {'case': 'async-expiry-replay-202-get-canonical-timeout', 'upstreamCalls': 0}

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--case', choices=['depth', 'estimate', 'expiry', 'async-refusal', 'disabled-retry', 'disabled-retry-readers2', 'async-depth', 'deadline-overflow', 'deadline-overflow-priority', 'async-timeout-replay', 'all'], default='all')
    args = parser.parse_args()
    cases = {'async-timeout-replay': async_timeout_replay, 'deadline-overflow-priority': lambda binary, root: deadline_overflow(binary, root, True), 'deadline-overflow': deadline_overflow, 'depth': depth, 'estimate': estimate, 'expiry': expiry, 'async-refusal': async_refusal, 'async-depth': async_depth, 'disabled-retry': disabled_direct_retry,
             'disabled-retry-readers2': lambda binary, root: disabled_direct_retry(binary, root, 2)}
    for name, run in cases.items():
        if args.case not in ('all', name):
            continue
        with tempfile.TemporaryDirectory(prefix='nanofaas-sync-root-') as tmp:
            print(json.dumps(run(args.binary.resolve(), Path(tmp))), flush=True)
