#!/usr/bin/env python3
"""Recorded Binder observations plus source validation through native startup."""
import argparse, hashlib, json, os, subprocess
from pathlib import Path
p=argparse.ArgumentParser(); p.add_argument('--binary',type=Path,required=True)
a=p.parse_args(); binary=a.binary.resolve(strict=True)
env={k:v for k,v in os.environ.items() if not k.startswith(('NANOFAAS_','SYNCQUEUE_','SYNC_QUEUE_'))}
def run(options=(),extra=None):
 return subprocess.run([str(binary),'--dump-config',*options],env={**env,**(extra or {})},capture_output=True,text=True,timeout=5)
oracle=Path('tools/java-oracles/sync-properties-binding/results.tsv')
observations=0; validation=0
for line in oracle.read_text().splitlines():
 name, encoded, expected=line.split('\t'); value=bytes.fromhex(encoded).decode()
 result=run(['--sync-queue.'+name+'='+value])
 # Real Binder fixture omitted Bean Validation: null durations/nonpositive
 # max-depth bind, then source @NotNull/@Positive reject at startup.
 invalid_validation=expected=='null' or (name=='max-depth' and expected in ('0','-1'))
 if expected.startswith('ERROR:') or invalid_validation:
  assert result.returncode!=0 and 'sync-queue.'+name in result.stderr,(line,result.stderr,result.stdout)
  validation+=int(invalid_validation)
 else:
  assert result.returncode==0,(line,result.stderr)
  config=json.loads(result.stdout)['sync_queue']; field=name.replace('-','_')
  if expected in ('true','false'): wanted=expected=='true'
  elif expected.startswith('PT'):
   field+='_nanos'; wanted={'PT-0.000000001S':-1,'PT0S':0}[expected]
  else:wanted=int(expected)
  assert config[field]==wanted,(line,config)
 observations+=1
cases=[
 ({'SYNCQUEUE_ENABLED':'false'},[],False),
 ({'SYNCQUEUE_ENABLED':'false'},['--sync-queue.enabled=yes'],True),
 ({'SYNCQUEUE_ENABLED':'true'},['--sync-queue.enabled=no'],False),
 ({},['--sync-queue.enabled=no','--sync-queue.enabled=yes'],True),
]
for extra,options,wanted in cases:
 result=run(options,extra); assert result.returncode==0,result.stderr
 assert json.loads(result.stdout)['sync_queue']['enabled']==wanted,(extra,options,result.stdout)
print(json.dumps({'binarySha256':hashlib.sha256(binary.read_bytes()).hexdigest(),'binderRows':observations,
 'sourceValidationOverrides':validation,'precedenceCases':len(cases),
 'scope':'Native startup against real Binder component observations; five final rejections follow source Bean Validation constraints, not an executed Java context.'}))
