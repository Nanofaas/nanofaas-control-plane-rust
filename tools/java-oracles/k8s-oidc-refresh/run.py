#!/usr/bin/env python3
"""Replay original OIDC resolver against a synthetic loopback HTTP issuer."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--jdk', type=Path, required=True)
    parser.add_argument('--jar-dir', type=Path, action='append', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    bundle = Path(__file__).resolve().parent
    provenance = json.loads((bundle.parent / 'k8s-proactive-refresh/provenance.json').read_text())
    env_source = bundle.parent / 'k8s-exec-outcomes/run.py'
    spec = importlib.util.spec_from_file_location('exec_outcomes_runner', env_source)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    jars = []
    for item in provenance['external_jars']:
        jar = next((p for folder in args.jar_dir
                    if (p := folder / item['name']).exists() and
                    hashlib.sha256(p.read_bytes()).hexdigest() == item['sha256']), None)
        assert jar is not None, 'Missing or different JAR: ' + item['name']
        jars.append(str(jar.resolve()))
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    cp = ':'.join(jars)
    env = runner.safe_env()
    subprocess.run([str(args.jdk.resolve() / 'bin/javac'), '-sourcepath', '',
                    '-cp', cp, '-d', str(out), str(bundle / 'OidcRefreshProbe.java')],
                   check=True, capture_output=True, timeout=60, env=env)
    result = subprocess.run([str(args.jdk.resolve() / 'bin/java'), '-cp',
                             str(out) + ':' + cp, 'OidcRefreshProbe'],
                            check=True, capture_output=True, timeout=60, env=env)
    actual = [json.loads(line) for line in result.stdout.decode().splitlines()]
    (out / 'results.json').write_text(json.dumps(actual, indent=2) + '\n')
    expected = [
        dict(case='missing-ca', token=None, failure='java.lang.NullPointerException',
             failureSite='java.util.Base64$Decoder.decode', requests=[],
             persistedToken='synthetic-initial', persistedRefresh='synthetic-refresh'),
        dict(case='empty-explicit-ca', token='synthetic-new', failure=None,
             failureSite=None, requests=['GET /issuer/.well-known/openid-configuration', 'POST /token'],
             persistedToken='synthetic-new', persistedRefresh='synthetic-next-refresh'),
        dict(case='no-refresh-token', token='synthetic-initial', failure=None,
             failureSite=None, requests=[], persistedToken='synthetic-initial', persistedRefresh=None),
    ]
    assert actual == expected, actual
    print(json.dumps({'observations': len(actual), 'jar_count': len(jars),
                      'original_application_sources': 0, 'matched': True}))


if __name__ == '__main__':
    main()
