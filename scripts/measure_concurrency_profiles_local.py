#!/usr/bin/env python3
"""Local mixed-controller registration/removal RSS checkpoints; no invocation workload."""
import argparse
import hashlib
import http.client
import json
from pathlib import Path
import platform
import statistics
import sys
import tempfile
import time
sys.path.insert(0,str(Path('scripts').resolve()))
from check_async_queue_local import server, request, rss
from check_application_counters_local import args_for

MODES=('FIXED','STATIC_PER_POD','ADAPTIVE_PER_POD','BUDGETED','SOJOURN')

def scrape(management,pid):
    size=0; samples=0; decisions=0; pending=b''; observed=[rss(pid)]
    connection=http.client.HTTPConnection('127.0.0.1',management,timeout=10)
    try:
        connection.request('GET','/actuator/prometheus')
        response=connection.getresponse();assert response.status==200
        while True:
            chunk=response.read(65536);observed.append(rss(pid))
            if not chunk:break
            size+=len(chunk)
            lines=(pending+chunk).split(b'\n');pending=lines.pop()
            for line in lines:
                samples+=line.startswith(b'function_latency_ms_seconds_count{')
                decisions+=line.startswith(b'function_target_inflight_per_pod{')
        assert not pending,'incomplete metrics line'
    finally:connection.close()
    return {'scrapeBytes':size,'functionTimers':samples,'controllerDecisions':decisions,
            'maxObservedDuringScrapeRssBytes':max(observed),'afterScrapeRssBytes':rss(pid)}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary',type=Path,required=True)
    p.add_argument('--composition',choices=('async','sync','both'),default='both')
    p.add_argument('--functions',type=int,default=64)
    p.add_argument('--repeats',type=int,default=3)
    p.add_argument('--cycles',type=int,default=5)
    p.add_argument('--profiles',nargs='+',choices=('basic','advanced','soak'),default=['basic','advanced','soak'])
    a=p.parse_args();assert 1<=a.functions<=128 and 1<=a.repeats<=5 and 1<=a.cycles<=10
    binary=a.binary.resolve();runs=[]
    for profile in a.profiles:
        for repeat in range(a.repeats):
            with tempfile.TemporaryDirectory(prefix='nanofaas-controller-footprint-') as tmp:
                extra=(*args_for(a.composition),'--metrics-profile',profile,
                       '--nanofaas.concurrency-control.poll-interval-ms=50')
                with server(binary,Path(tmp),extra_args=extra) as(api,management,pid):
                    run={'profile':profile,'repeat':repeat,'readyRssBytes':rss(pid),'cycles':[]}
                    for cycle in range(a.cycles):
                        for i in range(a.functions):
                            mode=MODES[i%len(MODES)]
                            control={'mode':mode}
                            if mode in ('STATIC_PER_POD','ADAPTIVE_PER_POD'):control['targetInFlightPerPod']=2
                            if mode in ('BUDGETED','SOJOURN'):control['targetLatencyMs']=100
                            body={'name':f'function-{i:03d}','image':'unused','executionMode':'EXTERNAL',
                                  'endpointUrl':'http://127.0.0.1:1/','concurrency':4,'queueSize':16,
                                  'maxRetries':0,'timeoutMs':30000,'scalingConfig':{'concurrencyControl':control}}
                            status,_,answer=request(api,'POST','/v1/functions',body)
                            assert status==201,(status,answer)
                        time.sleep(.15) # three diagnostic polling periods; not a timing guarantee
                        registered=rss(pid);measured=scrape(management,pid)
                        assert measured['functionTimers']==a.functions,measured
                        assert measured['controllerDecisions']==(0 if profile=='basic' else a.functions),measured
                        for i in range(a.functions):
                            status,_,answer=request(api,'DELETE',f'/v1/functions/function-{i:03d}')
                            assert status==204,(status,answer)
                        time.sleep(.15)
                        empty=scrape(management,pid)
                        assert empty['functionTimers']==0 and empty['controllerDecisions']==0,empty
                        status,_,listed=request(api,'GET','/v1/functions')
                        assert status==200 and listed==[],(status,listed)
                        run['cycles'].append({'cycle':cycle,'registeredRssBytes':registered,**measured,
                                              'afterRemovalRssBytes':rss(pid),'emptyCatalog':True,'removedMetricFamilies':True})
                    runs.append(run)
    medians={}
    for profile in a.profiles:
        selected=[r for r in runs if r['profile']==profile]
        medians[profile]={'readyRssBytes':statistics.median(r['readyRssBytes'] for r in selected),'cycles':[]}
        for cycle in range(a.cycles):
            medians[profile]['cycles'].append({key:statistics.median(r['cycles'][cycle][key] for r in selected)
                for key in ('registeredRssBytes','afterScrapeRssBytes','maxObservedDuringScrapeRssBytes','afterRemovalRssBytes','scrapeBytes')})
    report={'binarySha256':hashlib.sha256(binary.read_bytes()).hexdigest(),'executableBytes':binary.stat().st_size,
            'composition':a.composition,'platform':platform.platform(),'functions':a.functions,'repeats':a.repeats,'cycles':a.cycles,
            'modes':MODES,'pollIntervalMs':50,'settleWaitMs':150,
            'scope':'Fresh processes, repeated register/scrape/remove of inert EXTERNAL functions across five controller modes. No endpoint contacted. ADVANCED/SOAK confirm every controller decision; BASIC hides these gauges and uses only the settle wait. RSS checkpoints and maximum observed during chunked scrape, not continuous peak/HWM, invocation workload, soak, full-port or edge certification. Allocator retention after removal is not itself a leak.',
            'runs':runs,'medians':medians}
    print(json.dumps(report,indent=2))
if __name__=='__main__':main()
