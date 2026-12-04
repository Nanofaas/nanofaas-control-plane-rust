#!/usr/bin/env python3
"""Probe original ExecCredential scalar coercion and ignored fields, locally."""
import argparse
import hashlib
import importlib.util
import json
import subprocess
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--jdk', type=Path, required=True)
    parser.add_argument('--jar-dir', type=Path, action='append', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    bundle = Path(__file__).resolve().parent
    original = bundle.parent / 'k8s-exec-outcomes'
    provenance = json.loads((original / 'provenance.json').read_text())
    spec = importlib.util.spec_from_file_location('exec_outcomes_runner', original / 'run.py')
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    jars = []
    for item in provenance['external_jars']:
        candidates = [folder / item['name'] for folder in args.jar_dir]
        jar = next((p for p in candidates if p.exists() and
                    hashlib.sha256(p.read_bytes()).hexdigest() == item['sha256']), None)
        assert jar is not None, 'Missing or different JAR: ' + item['name']
        jars.append(str(jar.resolve()))
    cases = json.loads((bundle / 'cases.json').read_text())
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    env = runner.safe_env()
    cp = ':'.join(jars)
    subprocess.run([str(args.jdk.resolve() / 'bin/javac'), '-sourcepath', '',
                    '-cp', cp, '-d', str(out), str(bundle / 'ExecParsingProbe.java')],
                   check=True, capture_output=True, timeout=60, env=env)
    result = subprocess.run([str(args.jdk.resolve() / 'bin/java'), '-cp',
                             str(out) + ':' + cp, 'ExecParsingProbe',
                             *(case['input'] for case in cases)],
                            check=True, capture_output=True, timeout=30, env=env)
    actual = result.stdout.decode().splitlines()
    (out / 'results.json').write_text(json.dumps(actual, indent=2) + '\n')
    assert actual == [case['expected'] for case in cases], actual
    print(json.dumps({'observations': len(cases), 'jar_count': len(jars),
                      'original_application_sources': 0, 'matched': True}))


if __name__ == '__main__':
    main()
