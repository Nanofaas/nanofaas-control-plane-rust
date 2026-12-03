#!/usr/bin/env python3
"""Run original Fabric8 parser against pinned cases; no network or credentials."""
import argparse, base64, hashlib, json, os, subprocess
from pathlib import Path
p=argparse.ArgumentParser()
p.add_argument('--jdk',type=Path,required=True)
p.add_argument('--jar-dir',type=Path,action='append',required=True)
p.add_argument('--output',type=Path,required=True)
a=p.parse_args(); here=Path(__file__).resolve().parent
pro=json.loads((here/'provenance.json').read_text())
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
for name,want in pro['artifacts'].items():
 if sha(here/name)!=want:raise SystemExit('artifact hash mismatch: '+name)
jars=[]
for jar in pro['external_jars']:
 matches=[d/jar['name'] for d in a.jar_dir if (d/jar['name']).is_file()]
 matches=[x for x in matches if sha(x)==jar['sha256']]
 if not matches:raise SystemExit('missing pinned jar: '+jar['name'])
 jars.append(str(matches[0].resolve()))
a.output.mkdir(parents=True,exist_ok=False);classes=a.output/'classes';classes.mkdir();cp=os.pathsep.join(jars)
subprocess.run([str(a.jdk/'bin/javac'),'-cp',cp,'-d',str(classes),str(here/'RetryAfterParserProbe.java')],check=True)
cases=json.loads((here/'cases.json').read_text());wire=''.join(base64.b64encode(c['header'].encode()).decode()+'\t'+c['kind']+'\t'+str(c['value'])+'\n' for c in cases)
r=subprocess.run([str(a.jdk/'bin/java'),'-cp',str(classes.resolve())+os.pathsep+cp,'io.fabric8.kubernetes.client.http.RetryAfterParserProbe'],input=wire,text=True,capture_output=True,check=True)
assert r.stdout.splitlines()==list(map(str,range(len(cases))))
(a.output/'runtime.log').write_text(r.stderr)
(a.output/'results.json').write_bytes((here/'cases.json').read_bytes())
print(json.dumps({'cases':len(cases),'results_sha256':sha(a.output/'results.json')}))
