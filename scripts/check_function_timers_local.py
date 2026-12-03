#!/usr/bin/env python3
"""Independent actual-process timer checks; source-derived expectations."""
import argparse
import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import sys
import tempfile
import threading
sys.path.insert(0,str(Path('scripts').resolve()))
from check_async_queue_local import call, server, register, request, metrics, until, drained, upstream, terminal, enqueue
from check_application_counters_local import args_for, invoke
from check_outcome_counters_local import callback

BUCKET_LABELS=('+Inf', '0.001', '0.001048576', '0.001398101', '0.001747626', '0.002097151', '0.002446676', '0.002796201', '0.003145726', '0.003495251', '0.003844776', '0.004194304', '0.005592405', '0.006990506', '0.008388607', '0.009786708', '0.011184809', '0.01258291', '0.013981011', '0.015379112', '0.016777216', '0.022369621', '0.027962026', '0.033554431', '0.039146836', '0.044739241', '0.050331646', '0.055924051', '0.061516456', '0.067108864', '0.089478485', '0.111848106', '0.134217727', '0.156587348', '0.178956969', '0.20132659', '0.223696211', '0.246065832', '0.268435456', '0.357913941', '0.447392426', '0.536870911', '0.626349396', '0.715827881', '0.805306366', '0.894784851', '0.984263336', '1.073741824', '1.431655765', '1.789569706', '10.021590356', '11.453246121', '12.884901886', '14.316557651', '15.748213416', '17.179869184', '2.147483647', '2.505397588', '2.863311529', '22.906492245', '28.633115306', '3.22122547', '3.579139411', '3.937053352', '30.0', '4.294967296', '5.726623061', '7.158278826', '8.589934591')
BASE=('function_latency_ms_seconds','function_e2e_latency_ms_seconds')
DETAIL=('function_init_duration_ms_seconds','function_queue_wait_ms_seconds','function_completion_latency_ms_seconds')

def scrape(m):
    status,_,raw=call(m,'GET','/actuator/prometheus');assert status==200
    text=raw.decode()
    metadata=[tuple(line.split()[:3]) for line in text.splitlines() if line.startswith(('# HELP ','# TYPE '))]
    assert len(metadata)==len(set(metadata)),('duplicate metric metadata', [row for row in set(metadata) if metadata.count(row)>1])
    return text

def series(raw,name,**labels):
    found=[]
    for line in raw.splitlines():
        if line.startswith('#') or not line:continue
        key,val=line.split()[:2]
        if key.split('{',1)[0]!=name:continue
        tags=dict(re.findall(r'(\w+)="([^"]*)"',key))
        if tags==labels:found.append(float(val))
    assert len(found)==1,(name,labels,found)
    return found[0]

def count(raw,name,**labels):return series(raw,name+'_count',function='work',**labels)
def counts(m,latency,e2e,queue=None,init=None,path='sync',outcome='success'):
    raw=scrape(m)
    assert count(raw,BASE[0])==latency
    assert count(raw,BASE[1])==e2e
    if queue is not None:assert count(raw,DETAIL[1])==queue
    if init is not None:assert count(raw,DETAIL[0])==init
    if queue is not None:
        assert count(raw,DETAIL[2],path=path,outcome=outcome)==e2e
    return {'latency':latency,'e2e':e2e,'queue':queue,'init':init}

@contextlib.contextmanager
def cold_upstream(init=None,status=200):
    seen=[0]
    class Handler(BaseHTTPRequestHandler):
        protocol_version='HTTP/1.1'
        def log_message(self,*_):pass
        def do_POST(self):
            self.rfile.read(int(self.headers['Content-Length']));seen[0]+=1
            raw=json.dumps({'value':'ok'} if status==200 else {'code':'UPSTREAM_ERROR','message':'error'}).encode()
            self.send_response(status);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(raw)))
            self.send_header('X-Cold-Start','true')
            duration=init[min(seen[0]-1,len(init)-1)] if isinstance(init,list) else init
            if duration is not None:self.send_header('X-Init-Duration-Ms',str(duration))
            self.end_headers();self.wfile.write(raw)
    srv=ThreadingHTTPServer(('127.0.0.1',0),Handler);srv.daemon_threads=True
    t=threading.Thread(target=srv.serve_forever,daemon=True);t.start()
    try:yield srv.server_port,seen
    finally:srv.shutdown();srv.server_close();t.join(3)

def zero(binary,root,composition,profile):
    extra=(*args_for(composition),'--metrics-profile',profile)
    with server(binary,root,extra_args=extra) as(api,m,_):
        register(api,1);raw=scrape(m)
        for name in BASE:
            assert count(raw,name)==0
            assert series(raw,name+'_sum',function='work')==0
            assert series(raw,name+'_max',function='work')==0
            assert '# TYPE '+name+(' summary' if profile=='basic' else ' histogram') in raw
        assert series(raw,'nanofaas_metrics_profile',profile=profile)==1
        if profile=='basic':
            assert not any(n in raw for n in DETAIL)
            assert BASE[0]+'_bucket' not in raw
        else:
            for name in DETAIL[:2]:assert count(raw,name)==0
            for path in ('sync','async'):
                for outcome in ('success','error','timeout'):assert count(raw,DETAIL[2],path=path,outcome=outcome)==0
            buckets=[line for line in raw.splitlines() if line.startswith(BASE[0]+'_bucket{')]
            assert len(buckets)==69,len(buckets)
            assert {re.search(r'le="([^"]+)"',line).group(1) for line in buckets}==set(BUCKET_LABELS)
            assert series(raw,BASE[0]+'_bucket',function='work',le='+Inf')==0
            assert series(raw,BASE[0]+'_bucket',function='work',le='0.001')==0
            assert series(raw,BASE[0]+'_bucket',function='work',le='30.0')==0
        if composition=='core':assert 'scheduler_switch_duration_seconds' not in raw
        else:assert series(raw,'scheduler_switch_duration_seconds_count')==0
        return {'profile':profile,'registered':True}

def multiple_functions(binary,root,composition):
    with server(binary,root,extra_args=args_for(composition)) as(api,m,_):
        register(api,1)
        status,_,body=request(api,'POST','/v1/functions',{'name':'second','image':'unused','executionMode':'EXTERNAL','endpointUrl':'http://127.0.0.1:1/','concurrency':1,'queueSize':16,'maxRetries':0,'timeoutMs':30000})
        assert status==201,(status,body)
        raw=scrape(m)
        for name in BASE:
            assert count(raw,name)==0
            assert series(raw,name+'_count',function='second')==0
        return {'registered_functions':2,'metadata_unique':True}

def init_case(binary,root,composition,value):
    with cold_upstream(value) as(port,seen),server(binary,root,extra_args=args_for(composition)) as(api,m,_):
        register(api,port);status,_,ans=invoke(api,'cold',2000);assert status==200,(status,ans)
        until(lambda:drained(m));assert seen[0]==1
        assert 'coldStart' not in ans and 'initDurationMs' not in ans
        archived=until(lambda:terminal(api,ans['executionId']))
        assert archived['coldStart'] is True
        assert archived['initDurationMs']==(0 if value is None else None if value==-1 else value),archived
        result=counts(m,1,1,1,int(value is not None and value>=0))
        raw=scrape(m)
        expected=0 if value is None or value<0 else min(value*1000000,9223372036854775807)/1e9
        observed=series(raw,DETAIL[0]+'_sum',function='work');assert abs(observed-expected)<=max(1e-12,expected*1e-15),(observed,expected)
        invoke(api,'cold',2000);counts(m,1,1,1,int(value is not None and value>=0));assert seen[0]==1
        return result

def held_callback(binary,root,composition):
    with upstream() as(port,release,entered,seen),server(binary,root,extra_args=args_for(composition)) as(api,m,_):
        register(api,port);status,_,ans=invoke(api,'held');assert status==408 and entered.wait(3)
        counts(m,0,0,0,0);execution=ans['executionId']
        callback(api,execution,attempt=2);counts(m,0,0,0,0)
        callback(api,execution,attempt=1);callback(api,execution,attempt=1)
        until(lambda:terminal(api,execution));counts(m,1,1,1,0)
        assert metrics(m)['nanofaas_http_pool_active_connections']==1
        release.set();until(lambda:drained(m));assert seen[0]==1
        invoke(api,'held',2000);return counts(m,1,1,1,0)

def retry_final(binary,root,composition):
    extra=(*args_for(composition),'--nanofaas.retry.initial-backoff=10ms','--nanofaas.retry.max-backoff=10ms')
    with cold_upstream(7,503) as(port,seen),server(binary,root,extra_args=extra) as(api,m,_):
        register(api,port,retries=1);status,_,ans=invoke(api,'retry',2000);assert status==503,(status,ans)
        until(lambda:drained(m));assert seen[0]==2
        return counts(m,1,1,1,1,outcome='error')

def warm_refusal(binary,root,composition):
    with upstream() as(port,_,_,seen),server(binary,root,readers=1 if composition=='core' else 2,extra_args=args_for(composition)) as(api,m,_):
        register(api,port);status,_,ans=invoke(api,'refusal',2000)
        assert status==200 and ans['error']['code']=='INPUT_CAPACITY_EXHAUSTED',(status,ans)
        until(lambda:drained(m));assert seen[0]==0
        return counts(m,0,1,0,0,outcome='error')

def callback_category(binary,root,composition,code,outcome):
    with upstream() as(port,release,entered,seen),server(binary,root,extra_args=args_for(composition)) as(api,m,_):
        register(api,port);status,_,ans=invoke(api,'category');assert status==408 and entered.wait(3)
        execution=ans['executionId']
        body={'success':False,'error':{'code':code,'message':'category'},'statusCode':503}
        assert request(api,'POST','/v1/internal/executions/'+execution+':complete',body,{'X-Dispatch-Attempt':'1'})[0]==204
        until(lambda:terminal(api,execution));counts(m,1,1,1,0,outcome=outcome)
        release.set();until(lambda:drained(m));assert seen[0]==1
        return counts(m,1,1,1,0,outcome=outcome)

def d20_sum(binary,root,composition):
    with cold_upstream([9223372036854775807,1]) as(port,seen),server(binary,root,extra_args=args_for(composition)) as(api,m,_):
        register(api,port)
        for key in ('large','small'):
            status,_,ans=invoke(api,key,2000);assert status==200,(status,ans)
        until(lambda:drained(m));assert seen[0]==2
        result=counts(m,2,2,2,2)
        observed=series(scrape(m),DETAIL[0]+'_sum',function='work')
        expected=(9223372036854775807+1000000)/1e9
        assert observed>0 and abs(observed-expected)<=expected*1e-15,(observed,expected)
        result['sum']=observed
        return result

def discarded_archive(binary,root,composition):
    with cold_upstream(7) as(port,seen),server(binary,root,discard_outcome=True,extra_args=args_for(composition)) as(api,m,_):
        register(api,port);status,_,ans=invoke(api,'discard',2000);assert status==200,(status,ans)
        until(lambda:drained(m));counts(m,1,1,1,1)
        status,_,ans=invoke(api,'discard',2000);assert status==410,(status,ans)
        assert seen[0]==1
        return counts(m,1,1,1,1)

def queued_callback(binary,root,composition):
    with upstream() as(port,release,entered,seen),server(binary,root,extra_args=args_for(composition)) as(api,m,_):
        register(api,port);first=enqueue(api,'first');assert entered.wait(3)
        second=enqueue(api,'second');callback(api,second)
        assert until(lambda:terminal(api,second))['status']=='success'
        counts(m,0,1,0,0,path='async');assert seen[0]==1
        release.set();assert until(lambda:terminal(api,first))['status']=='success';until(lambda:drained(m))
        assert seen[0]==1
        return counts(m,1,2,1,0,path='async')

def passive_expiry(binary,root,composition):
    extra=(*args_for(composition),'--sync-queue.max-queue-wait=300ms')
    with upstream() as(port,release,entered,seen),server(binary,root,extra_args=extra) as(api,m,_):
        register(api,port);first=enqueue(api,'first');assert entered.wait(3)
        second=enqueue(api,'second');result=until(lambda:terminal(api,second))
        assert result['error']['code']=='QUEUE_TIMEOUT',result
        counts(m,0,1,0,0,path='async',outcome='timeout')
        release.set();assert until(lambda:terminal(api,first))['status']=='success';until(lambda:drained(m))
        raw=scrape(m);assert count(raw,BASE[0])==1 and count(raw,BASE[1])==2
        assert count(raw,DETAIL[2],path='async',outcome='timeout')==1
        assert count(raw,DETAIL[2],path='async',outcome='success')==1
        assert seen[0]==1
        return {'latency':1,'e2e':2,'timeout':1,'success':1}

def d18(binary,root,composition):
    with upstream() as(port,release,entered,seen),server(binary,root,readers=3,extra_args=args_for(composition)) as(api,m,_):
        register(api,port,retries=4);execution=enqueue(api,'held');assert entered.wait(3)
        callback(api,execution,False);counts(m,0,0,0,0,path='async',outcome='error')
        callback(api,execution,False);assert until(lambda:terminal(api,execution))['status']=='error'
        counts(m,0,1,0,0,path='async',outcome='error')
        release.set();until(lambda:drained(m));assert seen[0]==1
        return counts(m,0,1,0,0,path='async',outcome='error')

def replacement(binary,root,composition):
    with upstream() as(port,release,entered,seen),server(binary,root,extra_args=args_for(composition)) as(api,m,_):
        register(api,port);status,_,ans=invoke(api,'old');assert status==408 and entered.wait(3)
        assert request(api,'DELETE','/v1/functions/work')[0]==204
        assert 'function_latency_ms_seconds_count{function="work"}' not in scrape(m)
        register(api,port);counts(m,0,0,0,0)
        callback(api,ans['executionId']);counts(m,0,0,0,0)
        release.set();until(lambda:drained(m));assert seen[0]==1
        return counts(m,0,0,0,0)

CASES={**{'category_'+code:(lambda b,r,c,code=code,outcome=outcome:callback_category(b,r,c,code,outcome)) for code,outcome in [('TIMEOUT','timeout'),('QUEUE_TIMEOUT','timeout'),('EXECUTION_EXPIRED','error'),('lowercase_timeout','error')]},**{'zero_'+p:(lambda b,r,c,p=p:zero(b,r,c,p)) for p in ('basic','advanced','soak')},
       **{'init_'+name:(lambda b,r,c,v=value:init_case(b,r,c,v)) for name,value in [('absent',None),('zero',0),('negative',-1),('other_negative',-2),('positive',7),('large',9223372036854775807)]},
       'held_callback':held_callback,'retry_final':retry_final,'warm_refusal':warm_refusal,'queued_callback':queued_callback,'passive_expiry':passive_expiry,'d18':d18,'replacement':replacement,'d20_sum':d20_sum,'discarded_archive':discarded_archive,'multiple_functions':multiple_functions}
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--binary',type=Path,required=True);p.add_argument('--composition',choices=('core','async','sync','both'),required=True);p.add_argument('--case',choices=('all',*CASES),default='all');args=p.parse_args()
    for name,run in CASES.items():
        if args.case not in ('all',name):continue
        if args.composition=='core' and name in ('queued_callback','passive_expiry','d18'):continue
        if args.composition=='async' and name=='passive_expiry':continue
        with tempfile.TemporaryDirectory(prefix='nanofaas-timer-root-') as root:
            print(json.dumps({'case':name,'composition':args.composition,'result':run(args.binary.resolve(),Path(root),args.composition)}),flush=True)
