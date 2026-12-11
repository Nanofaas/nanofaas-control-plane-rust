#!/usr/bin/env python3
"""Bounded keyed retry workload against the Python SDK over loopback."""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import socket
import tempfile
import time

from check_async_queue_local import drained, request, server, until
from measure_support import sample_process, verify_artifact
from sdk_process_check import callback_observer, child, retry_proxy

BATCHES, KEYS_PER_BATCH, CLIENTS = 12, 40, 8
BATCH_INTERVAL_SECONDS = 2
TTL_SECONDS = 2
CALLBACK_PAYLOAD_BYTES = 8192


def run(artifact_dir, python, sdk_root, *, legacy_callbacks):
    binary = artifact_dir / 'nanofaas-control-plane'
    manifest = verify_artifact(binary, artifact_dir / 'artifact-manifest.json')
    assert manifest['profile'] == 'release' and not manifest['effectiveModules']
    key_count = BATCHES * KEYS_PER_BATCH
    fixture = Path(__file__).resolve().parents[1] / 'tests' / 'fixtures'
    with socket.socket() as reservation:
        reservation.bind(('127.0.0.1', 0))
        function_port = reservation.getsockname()[1]
    environment = {name: value for name, value in os.environ.items()
                   if not name.startswith('NANOFAAS_') and name not in ('PYTHONPATH', 'PYTHONHOME')}
    environment.update(
        PYTHONDONTWRITEBYTECODE='1', HANDLER_MODULE='sdk_function_python',
        PYTHONPATH=os.pathsep.join(map(str, (fixture, sdk_root / 'src'))),
    )
    if legacy_callbacks:
        environment['NANOFAAS_MAX_CALLBACK_PAYLOAD_BYTES'] = str(CALLBACK_PAYLOAD_BYTES)
    backoff = ('--nanofaas.retry.initial-backoff=10ms', '--nanofaas.retry.max-backoff=10ms')
    with tempfile.TemporaryDirectory(prefix='nanofaas-python-keyed-load-') as root, ExitStack() as stack:
        api, management, pid = stack.enter_context(server(binary, Path(root), ttl=f'{TTL_SECONDS}s', extra_args=backoff))
        callback_port, callbacks, changed = stack.enter_context(
            callback_observer(api, forward=legacy_callbacks, record_limit=key_count + 1))
        environment['CALLBACK_URL'] = f'http://127.0.0.1:{callback_port}/v1/internal/executions'
        stack.enter_context(child([str(python), '-B', '-m', 'uvicorn', 'nanofaas.runtime.app:app',
                                   '--host', '127.0.0.1', '--port', str(function_port), '--no-access-log'],
                                  environment, function_port, '/health'))
        proxy, dispatches, lock = stack.enter_context(retry_proxy(function_port, record_limit=2 * key_count))
        status, _, registration = request(api, 'POST', '/v1/functions', {
            'name': 'work', 'image': 'unused', 'executionMode': 'EXTERNAL',
            'endpointUrl': f'http://127.0.0.1:{proxy}/invoke', 'maxRetries': 1, 'concurrency': 32,
        })
        assert status == 201, registration
        initial = sample_process(pid)
        start = time.monotonic()
        results = []
        retained_keys = retained_outcomes = 0

        def invoke(index):
            value = {'status': 200, 'key': index, 'payload': 'x' * 1024}
            trace = f'original-sdk-{index}'
            headers = {'Idempotency-Key': f'load-{index}', 'X-Trace-Id': trace}
            path = '/v1/functions/work:invoke'
            code, _, result = request(api, 'POST', path, {'input': value}, headers)
            assert code == 200 and result['status'] == 'success', (index, code, result)
            identity = result['executionId']
            output = result['output']
            assert (output['input'], output['executionId'], output['traceId']) == (value, identity, trace)
            code, _, replay = request(api, 'POST', path, {'input': {'status': 500}}, headers)
            assert code == 200 and replay == result, (index, code, replay)
            return identity, trace, output

        with ThreadPoolExecutor(max_workers=CLIENTS) as pool:
            for batch in range(BATCHES):
                remaining = start + batch * BATCH_INTERVAL_SECONDS - time.monotonic()
                if remaining > 0:
                    time.sleep(remaining)
                first = batch * KEYS_PER_BATCH
                results.extend(pool.map(invoke, range(first, first + KEYS_PER_BATCH)))
                sample = until(lambda: drained(management))
                retained_keys = max(retained_keys, int(sample['idempotency_keys_held']))
                retained_outcomes = max(retained_outcomes, int(sample['execution_store_size']))
        elapsed = time.monotonic() - start

        with changed:
            if legacy_callbacks:
                assert changed.wait_for(lambda: len(callbacks) == key_count, timeout=5)
                receipts = {record['path']: record for record in callbacks}
                assert len(receipts) == key_count
            else:
                receipts = {}
                assert not callbacks, callbacks
        grouped = defaultdict(list)
        with lock:
            for record in dispatches:
                grouped[record['executionId']].append(record)
        assert len({identity for identity, _, _ in results}) == len(grouped) == key_count
        for identity, trace, output in results:
            first, second = grouped[identity]
            assert [first['attempt'], second['attempt']] == ['1', '2']
            assert first['trace'] == second['trace'] == trace and first['body'] == second['body']
            if legacy_callbacks:
                callback = receipts[f'/v1/internal/executions/{identity}:complete']
                assert (callback['status'], callback['attempt'], callback['trace']) == (204, '2', trace)
                assert callback['body']['output'] == output

        def emptied():
            sample = drained(management)
            return sample and sample['idempotency_keys_held'] == sample['execution_store_size'] == 0

        until(emptied, timeout=8)
        return {'sourceCommit': manifest['sourceCommit'], 'binarySha256': manifest['binarySha256'],
                'keys': key_count, 'replays': key_count, 'physicalAttempts': len(dispatches),
                'acknowledgedCallbacks': len(receipts), 'clients': CLIENTS, 'ttlSeconds': TTL_SECONDS,
                'batchIntervalSeconds': BATCH_INTERVAL_SECONDS, 'intervals': BATCHES,
                'sdkCallbackPayloadLimitBytes': CALLBACK_PAYLOAD_BYTES if legacy_callbacks else None,
                'elapsedSeconds': round(elapsed, 2), 'drainSeconds': round(time.monotonic() - start - elapsed, 2),
                'observedRetainedPeaks': {'keys': retained_keys, 'outcomes': retained_outcomes},
                'initialProcess': initial, 'afterDrainProcess': sample_process(pid)}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--python', type=Path, required=True)
    parser.add_argument('--sdk-root', type=Path, required=True)
    parser.add_argument('--callbacks', action='store_true',
                        help='Require callback delivery from a legacy Python SDK')
    args = parser.parse_args()
    print(json.dumps(run(args.artifact.resolve(strict=True), args.python.absolute(),
                         args.sdk_root.resolve(strict=True), legacy_callbacks=args.callbacks),
                     sort_keys=True))
