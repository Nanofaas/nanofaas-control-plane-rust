#!/usr/bin/env python3
"""Replay the original workload binder/profile filter against a real exporter."""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import urllib.request
import json

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--java-repo', type=Path, required=True)
parser.add_argument('--jdk', type=Path, required=True, help='JDK home containing bin/java and bin/javac')
parser.add_argument('--output', type=Path, required=True, help='new directory for sources/classes/JARs')
parser.add_argument('--dependency-cache', type=Path)
parser.add_argument('--download', action='store_true', help='allow missing official JAR downloads')
args = parser.parse_args()
here = Path(__file__).resolve().parent
provenance = json.loads((here / 'provenance.json').read_text())
args.output.mkdir(parents=True, exist_ok=False)
source = args.output / 'src'
classes = args.output / 'classes'
jars = args.output / 'jars'
for directory in (source, classes, jars):
    directory.mkdir()

def check(data, expected, description):
    if hashlib.sha256(data).hexdigest() != expected:
        raise RuntimeError(f'hash mismatch: {description}')

for item in provenance['unchangedProductionSources']:
    data = subprocess.check_output(['git', '-C', str(args.java_repo), 'show',
                                    provenance['baseline'] + ':' + item['source']])
    check(data, item['sha256'], item['source'])
    (source / Path(item['source']).name).write_bytes(data)
driver = (here / 'QueueMetricsExportProbe.java').read_bytes()
check(driver, provenance['driverSha256'], 'driver')
(source / 'QueueMetricsExportProbe.java').write_bytes(driver)
for item in provenance['dependencies']:
    if not item['file'].endswith('.jar'):
        continue
    cached = args.dependency_cache / item['file'] if args.dependency_cache else None
    if cached and not cached.is_file():
        cached = args.dependency_cache.parent / item['file']
    if cached and cached.is_file():
        data = cached.read_bytes()
    elif args.download:
        data = urllib.request.urlopen(item['url'], timeout=30).read()
    else:
        raise RuntimeError(f"missing {item['file']}; supply cache or --download")
    check(data, item['sha256'], item['file'])
    (jars / item['file']).write_bytes(data)
classpath = os.pathsep.join(str(p.resolve()) for p in sorted(jars.glob('*.jar')))
subprocess.run([str(args.jdk / 'bin/javac'), '-J-Xmx128m', '-J-XX:ActiveProcessorCount=2',
                '-sourcepath', '', '-cp', classpath, '-d', str(classes),
                *map(str, sorted(source.glob('*.java')))], check=True)
with (args.output / 'results.tsv').open('wb') as out:
    subprocess.run([str(args.jdk / 'bin/java'), '-Xmx32m', '-XX:ActiveProcessorCount=2',
                    '-cp', classpath + os.pathsep + str(classes.resolve()),
                    'it.unimib.datai.nanofaas.controlplane.config.QueueMetricsExportProbe'],
                   stdout=out, check=True)
actual = (args.output / 'results.tsv').read_bytes()
expected = (here / 'results.tsv').read_bytes()
check(expected, provenance['resultsSha256'], 'recorded results')
if actual != expected:
    raise RuntimeError('export differs from recorded observations; inspect results.tsv')
print('PASS: 15 exporter scrapes reproduced byte-for-byte; source and JAR hashes verified')
