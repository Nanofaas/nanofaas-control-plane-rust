#!/usr/bin/env python3
"""Independent real-process queue metric contracts; use only with async feature."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
from check_async_queue_local import upstream, server, register, enqueue, request, metrics, until, drained


def value(samples, name, **labels):
    wanted = name + '{' + ','.join(f'{key}="{val}"' for key, val in sorted(labels.items())) + '}'
    assert wanted in samples, f'missing metric {wanted}'
    return samples[wanted]


def gauges(binary, root, profile):
    with upstream() as (port, release, entered, count), server(
        binary, root, extra_args=('--metrics-profile', profile)
    ) as (api, management, _):
        register(api, port, queue=2)
        initial = metrics(management)
        assert value(initial, 'function_queue_depth', function='work') == 0
        assert value(initial, 'function_inFlight', function='work') == 0
        assert value(initial, 'function_dispatchable_backlog', function='work') == 0
        if profile == 'soak':
            assert value(initial, 'function_effective_concurrency', function='work') == 1
        else:
            assert not any(key.startswith('function_effective_concurrency{') for key in initial)
        assert value(initial, 'scheduler_active', strategy='per-function') == 1
        enqueue(api, 'first')
        assert entered.wait(5)
        enqueue(api, 'waiting')
        held = metrics(management)
        assert value(held, 'function_queue_depth', function='work') == 1
        assert value(held, 'function_inFlight', function='work') == 1
        assert value(held, 'function_dispatchable_backlog', function='work') == 0
        assert request(api, 'PATCH', '/v1/functions/work', {'concurrency': 2})[0] == 200
        until(lambda: count[0] == 2)
        active = metrics(management)
        assert value(active, 'function_queue_depth', function='work') == 0
        assert value(active, 'function_inFlight', function='work') == 2
        if profile == 'soak':
            assert value(active, 'function_effective_concurrency', function='work') == 2
        assert request(api, 'DELETE', '/v1/functions/work')[0] == 204
        deleted = metrics(management)
        assert not any('function="work"' in key for key in deleted)
        register(api, port, concurrency=3)
        replacement = metrics(management)
        assert value(replacement, 'function_inFlight', function='work') == 0
        assert value(replacement, 'function_queue_depth', function='work') == 0
        assert value(replacement, 'function_admitted_total', function='work', path='async') == 0
        enqueue(api, 'replacement-generation')
        until(lambda: count[0] == 3)
        current = metrics(management)
        assert value(current, 'function_inFlight', function='work') == 1
        assert value(current, 'function_admitted_total', function='work', path='async') == 1
        release.set()
        if profile == 'soak':
            until(lambda: drained(management))
        else:
            # BASIC deliberately omits the three SOAK ownership counters.
            until(lambda: all(metrics(management)[key] == 0 for key in (
                'execution_in_flight_records', 'nanofaas_http_pool_active_connections',
                'nanofaas_http_pool_pending_acquisitions')))
        after = metrics(management)
        assert value(after, 'function_inFlight', function='work') == 0
        assert value(after, 'function_admitted_total', function='work', path='async') == 1
        return {'case': 'gauges-physical-ownership-patch-and-generation', 'profile': profile}


def paths(binary, root):
    with upstream() as (port, release, entered, count), server(binary, root) as (api, management, _):
        register(api, port, queue=1)
        initial = metrics(management)
        for name in ['function_admitted_total', 'function_refused_total', 'function_replayed_total']:
            for path in ['sync', 'async']:
                assert value(initial, name, function='work', path=path) == 0
        first = enqueue(api, 'first', {'Idempotency-Key': 'replay'})
        assert entered.wait(5)
        assert enqueue(api, 'different-input', {'Idempotency-Key': 'replay'}) == first
        enqueue(api, 'pending')
        status, _, body = request(api, 'POST', '/v1/functions/work:enqueue', {'input': 'full'})
        assert status == 429 and body is None, (status, body)
        held = metrics(management)
        assert value(held, 'function_admitted_total', function='work', path='async') == 2
        assert value(held, 'function_refused_total', function='work', path='async') == 1
        assert value(held, 'function_replayed_total', function='work', path='async') == 1
        assert request(api, 'POST', '/v1/internal/executions/' + first + ':complete', {'success': True, 'output': 'chosen'})[0] == 204
        assert enqueue(api, 'different-again', {'Idempotency-Key': 'replay'}) == first
        assert value(metrics(management), 'function_replayed_total', function='work', path='async') == 2
        release.set()
        until(lambda: drained(management))
        assert count[0] == 2
        return {'case': 'async-admission-refusal-live-and-settled-replay'}



def waiter_replay(binary, root):
    with upstream() as (port, release, entered, count), server(
        binary, root, extra_args=(
            '--nanofaas.invocation-capacity.waiters-global=1',
            '--nanofaas.invocation-capacity.waiters-per-function=1',
        )
    ) as (api, management, _):
        register(api, port)
        execution_id = enqueue(api, 'original', {'Idempotency-Key': 'shared'})
        assert entered.wait(5)
        with ThreadPoolExecutor(max_workers=1) as callers:
            held = callers.submit(request, api, 'POST', '/v1/functions/work:invoke',
                                  {'input': 'ignored'},
                                  {'Idempotency-Key': 'shared', 'X-Timeout-Ms': '2000'})
            until(lambda: metrics(management)['execution_waiters_retained'] == 1)
            status, _, _ = request(api, 'POST', '/v1/functions/work:invoke',
                                   {'input': 'ignored-again'}, {'Idempotency-Key': 'shared'})
            assert status == 429, status
            sample = metrics(management)
            assert value(sample, 'function_replayed_total', function='work', path='sync') == 2
            assert value(sample, 'function_admitted_total', function='work', path='sync') == 0
            assert value(sample, 'function_refused_total', function='work', path='sync') == 0
            assert request(api, 'POST', '/v1/internal/executions/' + execution_id + ':complete',
                           {'success': True, 'output': 'chosen'})[0] == 204
            assert held.result(timeout=3)[0] == 200
        assert request(api, 'POST', '/v1/functions/work:invoke',
                       {'input': 'ignored-third'}, {'Idempotency-Key': 'shared'})[0] == 200
        assert value(metrics(management), 'function_replayed_total', function='work', path='sync') == 3
        assert count[0] == 1
        release.set()
        until(lambda: drained(management))
        return {'case': 'sync-replay-counted-before-waiter-refusal-and-terminal-replay',
                'replays': 3, 'upstreamCalls': count[0]}



def direct_paths(binary, root):
    with upstream() as (port, release, entered, count), server(
        binary, root, extra_args=('--nanofaas.admission.profile=DIRECT', '--nanofaas.invocation.async-enabled=true')
    ) as (api, management, _):
        register(api, port)
        status, _, _ = request(api, 'POST', '/v1/functions/work:enqueue', {'input': 'refused'})
        assert status == 429, status
        first, _, _ = request(api, 'POST', '/v1/functions/work:invoke', {'input': 'held'},
                              {'X-Timeout-Ms': '20'})
        assert first == 408, first
        assert entered.wait(5)
        second, _, _ = request(api, 'POST', '/v1/functions/work:invoke', {'input': 'capacity-full'})
        assert second == 429, second
        sample = metrics(management)
        assert value(sample, 'function_admitted_total', function='work', path='sync') == 2
        assert value(sample, 'function_refused_total', function='work', path='sync') == 0
        assert value(sample, 'function_admitted_total', function='work', path='async') == 0
        assert value(sample, 'function_refused_total', function='work', path='async') == 1
        assert count[0] == 1
        release.set()
        until(lambda: drained(management))
        return {'case': 'direct-capacity-refusal-still-counts-admission', 'syncAdmissions': 2}


def reader_paths(binary, root, readers):
    with upstream() as (port, release, entered, count), server(
        binary, root, readers=readers
    ) as (api, management, _):
        register(api, port)
        status, _, body = request(api, 'POST', '/v1/functions/work:enqueue', {'input': 'limited'})
        assert status == (500 if readers == 1 else 202), (status, body)
        until(lambda: drained(management))
        sample = metrics(management)
        assert value(sample, 'function_admitted_total', function='work', path='async') == readers - 1
        assert value(sample, 'function_refused_total', function='work', path='async') == 0
        assert count[0] == 0
        return {'case': 'queued-reader-limit-admission-accounting', 'readerLimit': readers,
                'admissions': readers - 1, 'upstreamCalls': 0}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    cases = {
        'gauges-basic': lambda binary, root: gauges(binary, root, 'basic'),
        'gauges-soak': lambda binary, root: gauges(binary, root, 'soak'),
        'paths': paths,
        'waiter-replay': waiter_replay,
        'direct-paths': direct_paths,
        'reader1': lambda binary, root: reader_paths(binary, root, 1),
        'reader2': lambda binary, root: reader_paths(binary, root, 2),
    }
    parser.add_argument('--case', choices=['all', *cases], default='all')
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    for case in cases if args.case == 'all' else [args.case]:
        with tempfile.TemporaryDirectory(prefix='nanofaas-queue-metric-root-') as temporary:
            print(json.dumps(cases[case](binary, Path(temporary))), flush=True)


if __name__ == '__main__':
    main()
