#!/usr/bin/env python3
"""Reproduce the original Java gateway boundary component observations locally."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def checked(data, expected, label):
    if hashlib.sha256(data).hexdigest() != expected:
        raise RuntimeError('SHA-256 mismatch: ' + label)
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--java-repo', type=Path, required=True)
    parser.add_argument('--jdk', type=Path, required=True)
    parser.add_argument('--dependency-cache', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    manifest = json.loads((root / 'provenance.json').read_text())
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        parser.error('--output must be an empty directory')
    sources = output / 'sources'
    sources.mkdir()
    inputs = []
    for item in manifest['sources']:
        data = subprocess.check_output(['git', '-C', str(args.java_repo.resolve()), 'show',
                                        manifest['sourceCommit'] + ':' + item['path']])
        target = sources / Path(item['path']).name
        if target.exists():
            raise RuntimeError('Source basename collision: ' + item['path'])
        target.write_bytes(checked(data, item['sha256'], item['path']))
        inputs.append(target)
    for item in manifest['fixtures']:
        target = output / item['path']
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(checked((root / item['path']).read_bytes(), item['sha256'], item['path']))
        inputs.append(target)
    driver = output / manifest['driver']
    driver.write_bytes(checked((root / manifest['driver']).read_bytes(), manifest['driverSha256'], manifest['driver']))
    inputs.append(driver)
    jars = []
    for item in manifest['dependencies']:
        jar = (args.dependency_cache / item['filename']).resolve()
        checked(jar.read_bytes(), item['sha256'], str(jar))
        jars.append(str(jar))
    classes = output / 'classes'
    compile_command = [str(args.jdk.resolve() / 'bin/javac'), '-J-Xmx128m',
                       '-J-XX:ActiveProcessorCount=2', '-sourcepath', '',
                       '-cp', ':'.join(jars), '-d', str(classes), *map(str, inputs)]
    subprocess.run(compile_command, check=True)
    run_command = [str(args.jdk.resolve() / 'bin/java'), '-Xmx32m', '-XX:ActiveProcessorCount=2',
                   '-cp', ':'.join([str(classes), *jars]),
                   'it.unimib.datai.nanofaas.controlplane.service.SyncGatewayBoundaryProbe']
    result = subprocess.check_output(run_command)
    (output / 'results.tsv').write_bytes(result)
    expected = checked((root / manifest['results']).read_bytes(), manifest['resultsSha256'], manifest['results'])
    if result != expected:
        raise RuntimeError('Gateway observations differ from recorded results')
    print('22 gateway boundary observations reproduced; 35 unchanged sources, 5 stand-ins, 2 cached JARs')


if __name__ == '__main__':
    main()
