#!/usr/bin/env python3
"""Independent active-completion observations; actual child server and HTTP."""
import argparse
import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import tempfile
import threading
sys.path.insert(0,str(Path('scripts').resolve()))
from check_async_queue_local import upstream, server, register, request, metrics, until, drained, terminal, enqueue
from check_application_counters_local import args_for, invoke

NAMES=('success','error','cold_start','warm_start')
def expect(management,success=0,error=0,cold=0,warm=0):
    sample=metrics(management)
    observed={n:sample.get('function_'+n+'_total{function="work"}') for n in NAMES}
    expected=dict(zip(NAMES,(success,error,cold,warm)))
    assert observed==expected,(observed,expected)
    return observed

def callback(api,execution,success=True,attempt=None):
    body={'success':success,'output':'callback'} if success else {'success':False,'error':{'code':'CALLBACK_ERROR','message':'held'},'statusCode':503}
    fields={} if attempt is None else {'X-Dispatch-Attempt':str(attempt)}
    status,_,answer=request(api,'POST','/v1/internal/executions/'+execution+':complete',body,fields)
    assert status==204,(status,answer)

@contextlib.contextmanager
def fixed_upstream(status=200,cold=False):
    count=[0]
    class Handler(BaseHTTPRequestHandler):
        protocol_version='HTTP/1.1'
        def log_message(self,*_):pass
        def do_POST(self):
            self.rfile.read(int(self.headers['Content-Length']));count[0]+=1
            raw=json.dumps({'value':'ok'} if status==200 else {'code':'UPSTREAM_ERROR','message':'error'}).encode()
            self.send_response(status)
            self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(raw)))
            if cold:self.send_header('X-Cold-Start','true');self.send_header('X-Init-Duration-Ms','7')
            self.end_headers();self.wfile.write(raw)
    fixture=ThreadingHTTPServer(('127.0.0.1',0),Handler);fixture.daemon_threads=True
    thread=threading.Thread(target=fixture.serve_forever,daemon=True);thread.start()
    try:yield fixture.server_port,count
    finally:fixture.shutdown();fixture.server_close();thread.join(timeout=3)

def basic(binary,root,composition):
    with server(binary,root,extra_args=(*args_for(composition),'--metrics-profile','basic')) as(api,m,_):
        register(api,1);return expect(m)

def normal(binary,root,composition,cold=False,error=False):
    extra=(*args_for(composition),'--nanofaas.retry.initial-backoff=10ms','--nanofaas.retry.max-backoff=10ms')
    with fixed_upstream(503 if error else 200,cold) as(port,count),server(binary,root,extra_args=extra) as(api,m,_):
        register(api,port,retries=int(error));expect(m)
        status,_,answer=invoke(api,'normal',2000)
        assert status==(503 if error else 200),(status,answer)
        until(lambda:drained(m));assert count[0]==(2 if error else 1)
        return expect(m,success=int(not error),error=int(error),cold=int(cold),warm=int(not cold))

def warm_refusal(binary,root,composition):
    with upstream() as(port,_,_,count),server(binary,root,readers=1 if composition=='core' else 2,extra_args=args_for(composition)) as(api,m,_):
        register(api,port);status,_,answer=invoke(api,'warm',2000)
        assert status==200 and answer['error']['code']=='INPUT_CAPACITY_EXHAUSTED',(status,answer)
        until(lambda:drained(m));assert count[0]==0
        return expect(m,error=1,warm=1)

def early_callback(binary,root,composition):
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=args_for(composition)) as(api,m,_):
        register(api,port)
        status,_,answer=invoke(api,'held');assert status==408 and entered.wait(3)
        execution=answer['executionId'];expect(m)
        callback(api,execution,False,attempt=2);expect(m)
        callback(api,execution,attempt=1);callback(api,execution,attempt=1)
        assert until(lambda:terminal(api,execution))['status']=='success'
        expect(m,success=1,warm=1)
        release.set();until(lambda:drained(m));assert count[0]==1
        return expect(m,success=1,warm=1)

def before_dispatch(binary,root,composition):
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=args_for(composition)) as(api,m,_):
        register(api,port);first=enqueue(api,'first');assert entered.wait(3)
        second=enqueue(api,'second');callback(api,second)
        assert until(lambda:terminal(api,second))['status']=='success'
        expect(m,success=1,warm=1);assert count[0]==1
        release.set();assert until(lambda:terminal(api,first))['status']=='success';until(lambda:drained(m))
        assert count[0]==1
        return expect(m,success=2,warm=2)

def replacement(binary,root,composition):
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=args_for(composition)) as(api,m,_):
        register(api,port);status,_,answer=invoke(api,'old');assert status==408 and entered.wait(3)
        assert request(api,'DELETE','/v1/functions/work')[0]==204
        register(api,port);expect(m);release.set()
        assert until(lambda:terminal(api,answer['executionId']))['status']=='success'
        until(lambda:drained(m));assert count[0]==1
        return expect(m)

def d18(binary,root,composition):
    with upstream() as(port,release,entered,count),server(binary,root,readers=3,extra_args=args_for(composition)) as(api,m,_):
        register(api,port,retries=4);execution=enqueue(api,'held');assert entered.wait(3)
        callback(api,execution,False);expect(m)
        callback(api,execution,False)
        assert until(lambda:terminal(api,execution))['status']=='error'
        expect(m,error=1);release.set();until(lambda:drained(m));assert count[0]==1
        return expect(m,error=1)

def passive_expiry(binary,root,composition):
    extra=(*args_for(composition),'--sync-queue.max-queue-wait=300ms')
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=extra) as(api,m,_):
        register(api,port);first=enqueue(api,'first');assert entered.wait(3)
        second=enqueue(api,'second');result=until(lambda:terminal(api,second))
        assert result['error']['code']=='QUEUE_TIMEOUT',result
        expect(m);release.set();assert until(lambda:terminal(api,first))['status']=='success'
        until(lambda:drained(m));assert count[0]==1
        return expect(m,success=1,warm=1)

def retry_overflow(binary,root,composition):
    extra=(*args_for(composition),'--sync-queue.enabled=false','--sync-queue.max-queue-wait=9223372036854775807s',
           '--nanofaas.retry.initial-backoff=10ms','--nanofaas.retry.max-backoff=10ms')
    with fixed_upstream(503,True) as(port,count),server(binary,root,extra_args=extra) as(api,m,_):
        register(api,port,retries=1);status,_,answer=invoke(api,'overflow',2000)
        assert status==503,(status,answer);until(lambda:drained(m));assert count[0]==1
        return expect(m,error=1)

CASES={'basic':basic,'warm_success':normal,'cold_success':lambda b,r,c:normal(b,r,c,True),
       'warm_final_error':lambda b,r,c:normal(b,r,c,False,True),'cold_final_error':lambda b,r,c:normal(b,r,c,True,True),
       'warm_refusal':warm_refusal,'early_callback':early_callback,'before_dispatch':before_dispatch,
       'replacement':replacement,'d18':d18,'passive_expiry':passive_expiry,'retry_overflow':retry_overflow}
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--binary',type=Path,required=True)
    p.add_argument('--composition',choices=('core','async','sync','both'),required=True)
    p.add_argument('--case',choices=('all',*CASES),default='all');args=p.parse_args()
    for name,run in CASES.items():
        if args.case!='all' and name!=args.case:continue
        if args.composition=='core' and name in ('before_dispatch','d18','passive_expiry','retry_overflow'):continue
        if args.composition=='async' and name in ('passive_expiry','retry_overflow'):continue
        with tempfile.TemporaryDirectory(prefix='nanofaas-outcome-root-') as root:
            print(json.dumps({'case':name,'composition':args.composition,'counters':run(args.binary.resolve(),Path(root),args.composition)}),flush=True)
