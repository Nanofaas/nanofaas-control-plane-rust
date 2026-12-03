#!/usr/bin/env python3
"""Compile seven unchanged Java sources and check the provider limit expression with the real pool locally."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def digest(data):
    return hashlib.sha256(data).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--java-repo', type=Path, required=True)
    parser.add_argument('--jdk', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    bundle = Path(__file__).resolve().parent
    provenance = json.loads((bundle / 'provenance.json').read_text())
    for name, key in [('PoolLimitOverflowProbe.java', 'driver_sha256'), ('results.jsonl', 'results_sha256')]:
        assert digest((bundle / name).read_bytes()) == provenance[key], name
    for item in provenance['reference_sources']:
        data = subprocess.check_output(['git', '-C', str(args.java_repo.resolve()), 'show', provenance['baseline'] + ':' + item['path']])
        assert digest(data) == item['sha256'], item['path']
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    source = output / 'src'
    source.mkdir()
    files = []
    for item in provenance['original_sources']:
        data = subprocess.check_output(['git', '-C', str(args.java_repo.resolve()), 'show', provenance['baseline'] + ':' + item['path']])
        assert digest(data) == item['sha256'], item['path']
        path = source / Path(item['path']).name
        path.write_bytes(data)
        files.append(str(path))
    files.append(str(bundle / 'PoolLimitOverflowProbe.java'))
    classes = output / 'classes'
    classes.mkdir()
    with (output / 'compile.log').open('w') as log:
        subprocess.run([str(args.jdk.resolve() / 'bin/javac'), '-sourcepath', '', '-d', str(classes), *files], stdout=log, stderr=subprocess.STDOUT, check=True, timeout=60)
    result = subprocess.run([str(args.jdk.resolve() / 'bin/java'), '-cp', str(classes), 'PoolLimitOverflowProbe'], capture_output=True, check=True, timeout=15)
    canonical = ''.join(json.dumps(json.loads(line), sort_keys=True, separators=(',', ':')) + '\n' for line in result.stdout.decode().splitlines()).encode()
    (output / 'results.jsonl').write_bytes(canonical)
    (output / 'runtime.log').write_bytes(result.stderr)
    assert canonical == (bundle / 'results.jsonl').read_bytes(), 'Original outcome differs'
    print(json.dumps({'observations': 4, 'sha256': digest(canonical), 'original_sources': 7, 'standins': 0}))


if __name__ == '__main__':
    main()
