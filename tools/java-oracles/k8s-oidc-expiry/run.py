#!/usr/bin/env python3
"""Reproduce original Fabric8 OIDC expiry classification, without HTTP."""
import argparse
import base64
import hashlib
import importlib.util
import json
import subprocess
import time
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--jdk', type=Path, required=True)
    parser.add_argument('--jar-dir', type=Path, action='append', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    # Keep fixed payloads reproducible; fail explicitly after the fixture's
    # lifetime instead of reclassifying a genuinely expired token as a bug.
    assert 946684810 < time.time() < 1893455900, 'Fixture clock outside 2000–2029'
    bundle = Path(__file__).resolve().parent
    original = bundle.parent / 'k8s-exec-outcomes'
    provenance = json.loads((original / 'provenance.json').read_text())
    spec = importlib.util.spec_from_file_location('exec_outcomes_runner', original / 'run.py')
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    jars = []
    for item in provenance['external_jars']:
        jar = next((p for folder in args.jar_dir
                    if (p := folder / item['name']).exists() and
                    hashlib.sha256(p.read_bytes()).hexdigest() == item['sha256']), None)
        assert jar is not None, 'Missing or different JAR: ' + item['name']
        jars.append(str(jar.resolve()))
    cases = [
        ('future-normal', {'exp': 1893456000}, False),
        ('future-wide', {'exp': 4102444800}, True),
        ('future-url', {'exp': 1893456000, 'x': '?'}, True),
        ('expired', {'exp': 946684800}, True),
    ]
    tokens = ['e30.' + base64.urlsafe_b64encode(
        json.dumps(payload, separators=(',', ':')).encode()).decode().rstrip('=')
        + '.eA' for _, payload, _ in cases]
    assert '_' in tokens[2].split('.')[1]
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    cp = ':'.join(jars)
    env = runner.safe_env()
    subprocess.run([str(args.jdk.resolve() / 'bin/javac'), '-sourcepath', '',
                    '-cp', cp, '-d', str(out), str(bundle / 'OidcExpiryProbe.java')],
                   check=True, capture_output=True, timeout=60, env=env)
    result = subprocess.run([str(args.jdk.resolve() / 'bin/java'), '-cp',
                             str(out) + ':' + cp, 'OidcExpiryProbe', *tokens],
                            check=True, capture_output=True, timeout=30, env=env)
    actual = result.stdout.decode().splitlines()
    assert actual == [str(expired).lower() for _, _, expired in cases], actual
    observations = [{'case': name, 'payload': payload, 'java_expired': expired}
                    for name, payload, expired in cases]
    (out / 'results.json').write_text(json.dumps(observations, indent=2) + '\n')
    print(json.dumps({'observations': len(cases), 'jar_count': len(jars),
                      'original_application_sources': 0, 'matched': True}))


if __name__ == '__main__':
    main()
