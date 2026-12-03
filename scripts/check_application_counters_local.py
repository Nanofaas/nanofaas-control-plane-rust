#!/usr/bin/env python3
"""Independent local process expectations for application counter integration."""
import argparse
import json
from pathlib import Path
import sys
import tempfile
sys.path.insert(0, str(Path('scripts').resolve()))
from check_async_queue_local import upstream, server, register, request, metrics, until, drained, terminal, enqueue
from check_sync_queue_local import retry_upstream

NAMES = ('enqueue', 'queue_rejected', 'dispatch', 'retry', 'timeout')

def counters(management):
    sample = metrics(management)
    result = {}
    for name in NAMES:
        key = 'function_' + name + '_total{function="work"}'
        assert key in sample, ('missing registered counter', key)
        result[name] = sample[key]
    return result

def expect(management, enqueue=0, queue_rejected=0, dispatch=0, retry=0, timeout=0):
    expected = dict(enqueue=enqueue, queue_rejected=queue_rejected, dispatch=dispatch, retry=retry, timeout=timeout)
    observed = counters(management)
    assert observed == expected, (observed, expected)
    return observed

def invoke(api, key, timeout=20):
    return request(api, 'POST', '/v1/functions/work:invoke', {'input': key},
                   {'Idempotency-Key': key, 'X-Timeout-Ms': str(timeout)})

def args_for(composition):
    if composition == 'core':
        return ()
    if composition == 'async':
        return ('--nanofaas.admission.profile=FUNCTION_QUEUE',)
    return ('--nanofaas.admission.profile=SYNC_QUEUE',
            '--nanofaas.invocation.async-enabled=true',
            '--sync-queue.admission-enabled=false', '--sync-queue.max-queue-wait=30s')

def lifecycle(binary, root, composition):
    queued = composition != 'core'
    with upstream() as (port, release, entered, count), server(binary, root, extra_args=args_for(composition)) as (api, management, _):
        register(api, port)
        expect(management)
        ids = []
        for _ in range(2):
            status, fields, answer = invoke(api, 'shared')
            assert status == 408, (status, answer)
            ids.append(answer['executionId'])
        assert ids[0] == ids[1] and entered.wait(3) and count[0] == 1
        expect(management, enqueue=int(queued), dispatch=1, timeout=2)
        assert request(api, 'PATCH', '/v1/functions/work', {'concurrency': 2})[0] == 200
        expect(management, enqueue=int(queued), dispatch=1, timeout=2)
        release.set()
        assert until(lambda: terminal(api, ids[0]))['status'] == 'success'
        until(lambda: drained(management))
        assert invoke(api, 'shared', 2000)[0] == 200
        settled = expect(management, enqueue=int(queued), dispatch=1, timeout=2)
        assert request(api, 'DELETE', '/v1/functions/work')[0] == 204
        sample = metrics(management)
        assert not any('function="work"' in key and key.startswith('function_') for key in sample), sample
        register(api, port)
        expect(management)
        return {'case':'timeout-replay-update-remove-reregister', 'composition':composition, 'settled':settled}

def retry_case(binary, root, composition):
    extra = (*args_for(composition), '--nanofaas.retry.initial-backoff=10ms', '--nanofaas.retry.max-backoff=10ms')
    with retry_upstream() as (port, count), server(binary, root, extra_args=extra) as (api, management, _):
        register(api, port, retries=1)
        status, _, answer = invoke(api, 'retry', 2000)
        assert status == 200 and answer['status'] == 'success', (status, answer)
        until(lambda: drained(management))
        result = expect(management, enqueue=1 if composition=='core' else 2, dispatch=2, retry=1)
        assert count[0] == 2
        return {'case':'actual-retry-publication-and-dispatch', 'composition':composition, 'counters':result}

def warm(binary, root, composition):
    readers = 1 if composition == 'core' else 2
    with upstream() as (port, _, _, count), server(binary, root, readers=readers, extra_args=args_for(composition)) as (api, management, _):
        register(api, port)
        status, _, answer = invoke(api, 'warm', 2000)
        assert status == 200 and answer['error']['code'] == 'INPUT_CAPACITY_EXHAUSTED', (status, answer)
        until(lambda: drained(management))
        result = expect(management, enqueue=int(composition!='core'))
        assert count[0] == 0
        return {'case':'warm-reader-refusal-is-not-dispatch', 'composition':composition, 'counters':result}

def d18(binary, root, composition):
    assert composition != 'core'
    with upstream() as (port, release, entered, count), server(binary, root, readers=3, extra_args=args_for(composition)) as (api, management, _):
        register(api, port, retries=4)
        execution = enqueue(api, 'retained')
        assert entered.wait(3)
        for code in ('FIRST_ERROR','SECOND_ERROR'):
            status, _, answer = request(api,'POST','/v1/internal/executions/'+execution+':complete',
                {'success':False,'error':{'code':code,'message':code},'statusCode':503})
            assert status == 204, (status,answer)
        result = until(lambda: terminal(api, execution))
        assert result['error']['code'] == 'SECOND_ERROR', result
        before = expect(management, enqueue=2, dispatch=1, retry=1)
        release.set(); until(lambda: drained(management))
        assert expect(management, enqueue=2, dispatch=1, retry=1) == before
        assert count[0] == 1
        return {'case':'d18-counts-only-prepared-retry', 'composition':composition, 'counters':before}

def full(binary, root, composition):
    assert composition != 'core'
    with upstream() as (port, release, entered, count), server(binary, root, extra_args=args_for(composition)) as (api, management, _):
        register(api, port, queue=1)
        first = enqueue(api, 1); assert entered.wait(3)
        second = enqueue(api, 2)
        status, _, answer = request(api,'POST','/v1/functions/work:enqueue',{'input':3})
        assert status == 429, (status,answer)
        expect(management, enqueue=2, dispatch=1, queue_rejected=1)
        release.set()
        for execution in (first,second):assert until(lambda: terminal(api, execution))['status']=='success'
        until(lambda: drained(management))
        return {'case':'queue-full-counts-once', 'composition':composition,
                'counters':expect(management, enqueue=2, dispatch=2, queue_rejected=1)}

def replacement(binary, root, composition):
    assert composition != 'core'
    with upstream() as (port, release, entered, count), server(binary, root, extra_args=args_for(composition)) as (api, management, _):
        register(api, port, retries=1)
        execution=enqueue(api,'old');assert entered.wait(3)
        assert request(api,'DELETE','/v1/functions/work')[0]==204
        register(api,port,retries=1)
        expect(management)
        assert request(api,'POST','/v1/internal/executions/'+execution+':complete',
                       {'success':False,'error':{'code':'OLD_ERROR','message':'old'},'statusCode':503})[0]==204
        answer=until(lambda:terminal(api,execution));assert answer['error']['code']=='OLD_ERROR',answer
        before=expect(management,queue_rejected=1)
        release.set();until(lambda:drained(management))
        assert expect(management,queue_rejected=1)==before and count[0]==1
        return {'case':'retired-retry-fenced-but-publication-refusal-name-scoped','composition':composition,'counters':before}

def basic(binary,root,composition):
    extra=(*args_for(composition),'--metrics-profile','basic')
    with server(binary,root,extra_args=extra) as(api,management,_):
        register(api,1)
        result=expect(management)
        return {'case':'basic-retains-all-five-scalars','composition':composition,'counters':result}

def retry_overflow(binary,root,composition):
    assert composition in ('sync','both')
    extra=(*args_for(composition),'--sync-queue.enabled=false',
           '--sync-queue.max-queue-wait=9223372036854775807s',
           '--nanofaas.retry.initial-backoff=10ms','--nanofaas.retry.max-backoff=10ms')
    with retry_upstream() as(port,count),server(binary,root,extra_args=extra) as(api,management,_):
        register(api,port,retries=1)
        status,_,answer=invoke(api,'overflow-retry',2000)
        assert status==503 and answer['status']=='error',(status,answer)
        until(lambda:drained(management))
        result=expect(management,dispatch=1,retry=1)
        assert count[0]==1
        return {'case':'generic-retry-overflow-counts-retry-not-refusal','composition':composition,'counters':result}

def direct_profile_callback(binary,root,composition,readers):
    assert composition!='core'
    with upstream() as(port,release,entered,count),server(binary,root,readers=readers,
            extra_args=('--nanofaas.admission.profile=DIRECT',)) as(api,management,_):
        register(api,port,retries=1)
        status,_,answer=invoke(api,'direct-callback')
        assert status==408 and entered.wait(3),(status,answer)
        execution=answer['executionId']
        assert request(api,'POST','/v1/internal/executions/'+execution+':complete',
                       {'success':False,'error':{'code':'DIRECT_ERROR','message':'held'},'statusCode':503})[0]==204
        outcome=until(lambda:terminal(api,execution));assert outcome['error']['code']=='DIRECT_ERROR',outcome
        # D18 explicitly preserves the existing native direct preparation path:
        # it has no queued reader to fail. Do not invent one to reproduce Java's bug.
        prepared=1
        before=expect(management,dispatch=1,timeout=1,retry=prepared,queue_rejected=prepared)
        release.set();until(lambda:drained(management))
        assert expect(management,dispatch=1,timeout=1,retry=prepared,queue_rejected=prepared)==before and count[0]==1
        return {'case':'direct-profile-refusal-after-input-preparation','composition':composition,'readers':readers,'counters':before}

CASES=dict(lifecycle=lifecycle,retry=retry_case,warm=warm,d18=d18,full=full,replacement=replacement,basic=basic,
           retry_overflow=retry_overflow,
           direct_profile_cap2=lambda b,r,c:direct_profile_callback(b,r,c,2),
           direct_profile_cap64=lambda b,r,c:direct_profile_callback(b,r,c,64))
if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary',type=Path,required=True)
    parser.add_argument('--composition',choices=('core','async','sync','both'),required=True)
    parser.add_argument('--case',choices=('all',*CASES),default='all')
    args=parser.parse_args();binary=args.binary.resolve()
    selected=CASES if args.case=='all' else {args.case:CASES[args.case]}
    for name,run in selected.items():
        if args.composition=='core' and name in ('d18','full','replacement','retry_overflow','direct_profile_cap2','direct_profile_cap64'):continue
        if name=='retry_overflow' and args.composition=='async':continue
        with tempfile.TemporaryDirectory(prefix='nanofaas-app-counter-root-') as root:
            print(json.dumps(run(binary,Path(root),args.composition)),flush=True)
