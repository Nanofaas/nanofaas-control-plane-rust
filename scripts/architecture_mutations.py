#!/usr/bin/env python3
"""Bounded capacity mutations in a clean source snapshot; never mutate the checkout."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=ROOT / 'target/architecture/mutations')
    parser.add_argument('--lifecycle-only', action='store_true', help='triage the lifecycle ownership survivor with its existing focused test')
    args = parser.parse_args()
    test_filter = ('capacity::application_metric_tests::generic_path_cells_are_lifecycle_owned_in_every_build'
                   if args.lifecycle_only else 'capacity_generation')
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    names = subprocess.check_output(['git', 'ls-files', '-z', '--cached', '--others', '--exclude-standard'], cwd=ROOT).decode().split('\0')
    # Include real source, build descriptors and the fixtures included by unit tests.
    paths = sorted({s for s in names if s and (s in ('Cargo.toml', 'Cargo.lock') or
                    s.startswith(('clients/', 'tools/xtask/', 'tests/', 'platform/', 'tools/java-oracles/'))) and (ROOT / s).is_file()})
    hashes = {s: hashlib.sha256((ROOT / s).read_bytes()).hexdigest() for s in paths}
    env = dict(os.environ, CARGO_NET_OFFLINE='true')
    env.setdefault('CARGO_TARGET_DIR', str(output / 'build'))
    env.setdefault('CARGO_BUILD_JOBS', '2')
    with tempfile.TemporaryDirectory(prefix='source-', dir=output) as directory:
        snapshot = Path(directory)
        for s in paths:
            dest = snapshot / s
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / s, dest)
        # Fail before mutation if a misspelled test selector would run zero tests.
        listing = subprocess.run(['cargo', 'test', '-p', 'nanofaas-control-plane', '--no-default-features',
                                  '--locked', '--offline', '--lib', test_filter, '--', '--list'],
                                 cwd=snapshot, env=env, text=True, capture_output=True, check=True)
        (output / 'tests.txt').write_text(listing.stdout + listing.stderr)
        tests = [line for line in listing.stdout.splitlines() if line.endswith(': test')]
        if not tests:
            raise RuntimeError(f'{test_filter} selector ran zero tests')
        command = ['cargo', 'mutants', '--in-place', '-p', 'nanofaas-control-plane',
                   '--no-default-features', '--no-config', '--file', 'platform/control-plane/core/execution-runtime/src/invocation/capacity.rs',
                   '--re', 'GenerationPhase::admits_new_work', '--exclude-re', 'delete field',
                   '--timeout', '30', '--build-timeout', '180', '--output', str(output)]
        listing = subprocess.run(command + ['--list', '--json'], cwd=snapshot, env=env,
                                 text=True, capture_output=True, check=True)
        selected = json.loads(listing.stdout)
        if not selected or len(selected) > 5:
            raise RuntimeError('unexpected mutation scope; review tool selection before running')
        if args.lifecycle_only:
            indices = [i for i, mutant in enumerate(selected)
                       if 'delete field lifecycle_owned' in mutant['name']
                       and mutant['function']['function_name'] == 'CapacityRegistry::install_generation']
            if len(indices) != 1:
                raise RuntimeError('lifecycle mutation not uniquely identified')
            command += ['--shard', f'{indices[0]}/{len(selected)}']
            narrowed = subprocess.run(command + ['--list', '--json'], cwd=snapshot, env=env,
                                      text=True, capture_output=True, check=True)
            if json.loads(narrowed.stdout) != [selected[indices[0]]]:
                raise RuntimeError('tool shard did not select the expected mutation')
            listing = narrowed
        (output / 'selected.json').write_text(listing.stdout)
        with (output / 'run.log').open('w') as log:
            result = subprocess.run(command + ['--', '--lib', test_filter], cwd=snapshot,
                                    env=env, stdout=log, stderr=subprocess.STDOUT)
    changed = [s for s, digest in hashes.items() if hashlib.sha256((ROOT / s).read_bytes()).hexdigest() != digest]
    if changed:
        raise RuntimeError(f'checkout changed during probe: {changed}')
    (output / 'source-hashes.json').write_text(json.dumps(hashes, indent=2) + '\n')
    print(f'Mutation exit={result.returncode}; inspect {output}/mutants.out/outcomes.json; no score threshold.')
    # Retain timeout/survivor status: advisory does not mean pretending failure passed.
    return result.returncode

if __name__ == '__main__':
    raise SystemExit(main())
