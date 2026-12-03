#!/usr/bin/env python3
"""Independent direct path-counter contracts; workload gauges require a queue module."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
import tempfile
sys.path.insert(0, str(Path(__file__).resolve().parent))
from check_async_queue_local import upstream,server,register,request,metrics,until,drained
from check_application_counters_local import invoke
from check_sync_queue_local import retry_upstream

def direct_args(composition):
    return () if composition=='core' else ('--nanofaas.admission.profile=DIRECT',)
def expect(management,composition,admitted=0,refused=0,replayed=0,inflight=0,effective=1,basic=False):
    sample=metrics(management)
    expected={f'function_{metric}_total{{function="work",path="{path}"}}': value if path=='sync' else 0
              for metric,value in [('admitted',admitted),('refused',refused),('replayed',replayed)] for path in ('sync','async')}
    workload=('function_queue_depth','function_dispatchable_backlog',
              'function_inFlight','function_effective_concurrency')
    if composition=='core':
        assert not any(k.startswith((*workload,'scheduler_','sync_queue_')) for k in sample),sample
    else:
        expected.update({'function_queue_depth{function="work"}':0,
                         'function_dispatchable_backlog{function="work"}':0,
                         'function_inFlight{function="work"}':inflight})
        key='function_effective_concurrency{function="work"}'
        if basic:assert key not in sample,sample
        else:expected[key]=effective
    observed={k:sample.get(k) for k in expected}
    assert observed==expected,(observed,expected)
    return observed

def zero(binary,root,composition,basic=False):
    extra=(*direct_args(composition),'--metrics-profile','basic' if basic else 'soak')
    with server(binary,root,extra_args=extra) as(api,m,_):
        register(api,1);value=expect(m,composition,basic=basic)
        assert request(api,'POST','/v1/functions/work:enqueue',{'input':1})[0]==501
        expect(m,composition,basic=basic)
        if composition=='core':
            assert not any(k.startswith(('scheduler_','sync_queue_')) for k in metrics(m))
        return value

def held_lifecycle(binary,root,composition):
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=direct_args(composition)) as(api,m,_):
        register(api,port)
        status,_,answer=invoke(api,'held');assert status==408 and entered.wait(3)
        execution=answer['executionId'];expect(m,composition,admitted=1,inflight=1)
        assert invoke(api,'held')[0]==408
        expect(m,composition,admitted=1,replayed=1,inflight=1)
        # Direct admission precedes physical capacity reservation. This is admitted,
        # not a generic queue refusal, even though its response is 429.
        assert invoke(api,'second')[0]==429
        expect(m,composition,admitted=2,replayed=1,inflight=1)
        assert request(api,'POST','/v1/internal/executions/'+execution+':complete',{'success':True,'output':'callback'})[0]==204
        expect(m,composition,admitted=2,replayed=1,inflight=1)
        assert metrics(m)['nanofaas_http_pool_active_connections']==1
        assert invoke(api,'held',2000)[0]==200
        expect(m,composition,admitted=2,replayed=2,inflight=1)
        assert request(api,'PATCH','/v1/functions/work',{'concurrency':2})[0]==200
        expect(m,composition,admitted=2,replayed=2,inflight=1,effective=2)
        assert request(api,'DELETE','/v1/functions/work')[0]==204
        assert not any('function="work"' in k for k in metrics(m))
        register(api,port);expect(m,composition)
        release.set();until(lambda:drained(m));assert count[0]==1
        return expect(m,composition)

def quota(binary,root,composition):
    extra=(*direct_args(composition),'--nanofaas.invocation-capacity.executions-global=1','--nanofaas.invocation-capacity.executions-per-function=1')
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=extra) as(api,m,_):
        register(api,port,concurrency=2)
        assert invoke(api,'held')[0]==408 and entered.wait(3)
        assert invoke(api,'quota')[0]==429
        expect(m,composition,admitted=1,inflight=1,effective=2)
        release.set();until(lambda:drained(m));assert count[0]==1
        return expect(m,composition,admitted=1,effective=2)

def waiter_replay(binary,root,composition):
    extra=(*direct_args(composition),'--nanofaas.invocation-capacity.waiters-global=1','--nanofaas.invocation-capacity.waiters-per-function=1')
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=extra) as(api,m,_),ThreadPoolExecutor(max_workers=1) as executor:
        register(api,port)
        first=executor.submit(invoke,api,'shared',2000);assert entered.wait(3)
        assert invoke(api,'shared')[0]==429
        expect(m,composition,admitted=1,replayed=1,inflight=1)
        release.set();assert first.result(timeout=3)[0]==200
        until(lambda:drained(m));assert count[0]==1
        return expect(m,composition,admitted=1,replayed=1)

def gone_replay(binary,root,composition):
    with upstream() as(port,release,_,count),server(binary,root,discard_outcome=True,extra_args=direct_args(composition)) as(api,m,_):
        register(api,port);release.set()
        assert invoke(api,'gone',2000)[0]==200
        until(lambda:drained(m))
        assert invoke(api,'gone',2000)[0]==410
        assert count[0]==1
        return expect(m,composition,admitted=1,replayed=1)

def core_retry(binary,root,composition):
    extra=('--nanofaas.retry.initial-backoff=10ms','--nanofaas.retry.max-backoff=10ms')
    with retry_upstream() as(port,count),server(binary,root,extra_args=extra) as(api,m,_):
        register(api,port,retries=1)
        assert invoke(api,'retry',2000)[0]==200
        until(lambda:drained(m));assert count[0]==2
        expect(m,composition,admitted=1)
        assert invoke(api,'retry',2000)[0]==200
        return expect(m,composition,admitted=1,replayed=1)

CASES={'zero_basic':lambda b,r,c:zero(b,r,c,True),'zero_soak':zero,'held_lifecycle':held_lifecycle,
       'quota_exclusion':quota,'waiter_replay':waiter_replay,'gone_replay':gone_replay,'core_retry':core_retry}
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--binary',type=Path,required=True)
    p.add_argument('--composition',choices=('core','async','sync','both'),required=True)
    p.add_argument('--case',choices=('all',*CASES),default='all');args=p.parse_args()
    for name,run in CASES.items():
        if args.case!='all' and name!=args.case:continue
        if name=='core_retry' and args.composition!='core':continue
        with tempfile.TemporaryDirectory(prefix='nanofaas-core-metrics-') as root:
            print(json.dumps({'case':name,'composition':args.composition,'metrics':run(args.binary.resolve(),Path(root),args.composition)}),flush=True)
