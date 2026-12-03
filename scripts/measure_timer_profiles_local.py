#!/usr/bin/env python3
"""Local registration/scrape RSS checkpoints, not workload or edge certification."""
import argparse
import hashlib
import http.client
import json
from pathlib import Path
import platform
import statistics
import sys
import tempfile
sys.path.insert(0,str(Path('scripts').resolve()))
from check_async_queue_local import server, request, rss
from check_application_counters_local import args_for

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--binary',type=Path,required=True)
p.add_argument('--composition',choices=('core','async','sync','both'),required=True)
p.add_argument('--functions',type=int,default=64)
p.add_argument('--repeats',type=int,default=3)
p.add_argument('--profiles',nargs='+',choices=('basic','advanced','soak'),default=['basic','advanced','soak'])
a=p.parse_args();assert 1<=a.functions<=128 and 1<=a.repeats<=5
binary=a.binary.resolve();rows=[]
for profile in a.profiles:
 for repeat in range(a.repeats):
  with tempfile.TemporaryDirectory(prefix='nanofaas-timer-footprint-') as root:
   extra=(*args_for(a.composition),'--metrics-profile',profile)
   with server(binary,Path(root),extra_args=extra) as(api,management,pid):
    ready=rss(pid)
    for i in range(a.functions):
     status,_,body=request(api,'POST','/v1/functions',{'name':f'function-{i:03d}','image':'unused','executionMode':'EXTERNAL','endpointUrl':'http://127.0.0.1:1/','concurrency':1,'queueSize':16,'maxRetries':0,'timeoutMs':30000})
     assert status==201,(status,body)
    registered=rss(pid);observed=[registered];size=0
    connection=http.client.HTTPConnection('127.0.0.1',management,timeout=10)
    try:
     connection.request('GET','/actuator/prometheus');response=connection.getresponse();assert response.status==200
     while True:
      chunk=response.read(65536)
      observed.append(rss(pid))
      if not chunk:break
      size+=len(chunk)
    finally:connection.close()
    rows.append({'profile':profile,'repeat':repeat,'readyRssBytes':ready,'registeredRssBytes':registered,'afterScrapeRssBytes':rss(pid),'maxObservedDuringScrapeRssBytes':max(observed),'scrapeBytes':size})
report={'binarySha256':hashlib.sha256(binary.read_bytes()).hexdigest(),'executableBytes':binary.stat().st_size,'composition':a.composition,'functions':a.functions,'repeats':a.repeats,'platform':platform.platform(),'scope':'Fresh processes, registration of inert EXTERNAL functions and one streamed metrics scrape. RSS checkpoints and maximum observed while reading the scrape, not continuously sampled peak, HWM, invocation workload, soak, full port or edge hardware certification. No endpoint contacted; SDKs unchanged.','runs':rows,'medians':{profile:{key:statistics.median(r[key] for r in rows if r['profile']==profile) for key in ('readyRssBytes','registeredRssBytes','afterScrapeRssBytes','maxObservedDuringScrapeRssBytes','scrapeBytes')} for profile in a.profiles}}
print(json.dumps(report,indent=2))
