"""Local debug ownership diagnostic; no new resource policy."""
import argparse
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
import time

from sdk_process_check import child, request
from check_async_queue_local import metrics
from check_retry_retention_local import memory, two_ports, wait_until

COUNT=32
BATCH=4
METADATA='x'*(512*1024)


def main(binary, report_path, source):
    release=threading.Event()
    ids=[]
    sizes=[]
    lock=threading.Lock()
    class Upstream(BaseHTTPRequestHandler):
        protocol_version='HTTP/1.1'
        def log_message(self,*_):pass
        def do_POST(self):
            self.connection.settimeout(15)
            received=len(self.rfile.read(int(self.headers['Content-Length'])))
            with lock:
                ids.append(self.headers['X-Execution-Id']);sizes.append(received)
            if not release.wait(15):raise TimeoutError('probe did not release its own upstream')
            payload=b'{"ok":true}'
            self.send_response(200)
            self.send_header('Content-Type','application/json')
            self.send_header('Content-Length',str(len(payload)))
            self.end_headers();self.wfile.write(payload)
    upstream=ThreadingHTTPServer(('127.0.0.1',0),Upstream)
    upstream.daemon_threads=True
    thread=threading.Thread(target=upstream.serve_forever,daemon=True);thread.start()
    api,management=two_ports()
    report={'kind':'callback/metadata ownership diagnostic, not nominal footprint',
            'source':source,'binarySha256':hashlib.sha256(binary.read_bytes()).hexdigest(),
            'scriptSha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            'logicalExecutionLimit':BATCH,'canonicalInputLimitBytes':1048576,
            'metadataBytesEach':len(METADATA),'snapshots':[]}
    command=[str(binary),'--experimental-in-memory','--listen',f'127.0.0.1:{api}',
             '--management-listen',f'127.0.0.1:{management}','--metrics-profile','soak',
             '--nanofaas.invocation-capacity.executions-global=4',
             '--nanofaas.invocation-capacity.executions-per-function=4',
             '--nanofaas.invocation-capacity.canonical-input-bytes-global=1048576',
             '--nanofaas.invocation-capacity.canonical-input-bytes-per-function=1048576']
    try:
        with child(command,{},management,'/actuator/health') as process:
            report['idle']=memory(process.pid)
            status,body=request(api,'POST','/v1/functions',{'name':'metadata-held','image':'unused',
                'executionMode':'EXTERNAL','endpointUrl':f'http://127.0.0.1:{upstream.server_port}/',
                'concurrency':COUNT,'timeoutMs':30000,'maxRetries':0})
            assert status==201,(status,body)
            for start in range(0,COUNT,BATCH):
                for i in range(start,start+BATCH):
                    status,body=request(api,'POST','/v1/functions/metadata-held:invoke',
                                        {'input':i,'metadata':{'padding':METADATA}}, {'X-Timeout-Ms':'10'})
                    assert status==408,(status,body)
                wait_until(lambda:len(ids)==start+BATCH)
                for eid in list(ids)[start:start+BATCH]:
                    status,body=request(api,'POST',f'/v1/internal/executions/{eid}:complete',
                                        {'success':True,'output':'done'},{'X-Dispatch-Attempt':'1'})
                    assert status==204,(status,body)
                wait_until(lambda:metrics(management)['invocation_execution_reservations']==0)
                snapshot=metrics(management)
                assert snapshot['nanofaas_http_pool_active_connections']==start+BATCH,snapshot
                assert snapshot['execution_in_flight_records']==snapshot['execution_waiters_retained']==0,snapshot
                report['snapshots'].append({'physicalRequests':len(ids),'upstreamBodyBytes':sum(sizes),
                                            'memory':memory(process.pid),'metrics':snapshot})
            time.sleep(.25)
            report['held']={'memory':memory(process.pid),'metrics':metrics(management)}
            assert request(management,'GET','/actuator/health')[0]==200
            release.set()
            wait_until(lambda:metrics(management)['invocation_canonical_input_bytes']==0)
            wait_until(lambda:metrics(management)['nanofaas_http_pool_active_connections']==0)
            time.sleep(.25)
            report['drained']={'memory':memory(process.pid),'metrics':metrics(management)}
            assert len(ids)==COUNT
        report['exitCode']=process.returncode
        assert process.returncode==0
        report['success']=True
    finally:
        release.set();upstream.shutdown();upstream.server_close();thread.join(timeout=5)
        report_path.write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps(report,indent=2))

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--report', required=True, type=Path)
    parser.add_argument('--source', required=True)
    args = parser.parse_args()
    main(args.binary.resolve(), args.report, args.source)
