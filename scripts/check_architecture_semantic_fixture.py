#!/usr/bin/env python3
"""Optional cargo-modules scope probe: real macro/build/cfg edges, not whole-project proof."""
import argparse
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]

def check(dot, expected):
    prefix = 'architecture_semantic_fixture::'
    cases = {'macro': 'domain::from_macro', 'build': 'generated::from_build',
             'feature': 'domain::from_feature', 'test': 'test_only::from_test'}
    for key, source in cases.items():
        edge = f'"{prefix}{source}" -> "{prefix}provider::Token" [label="uses"'
        if (edge in dot) != (key in expected):
            raise RuntimeError(f'unexpected semantic fixture coverage: {key}')

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=ROOT / 'target/architecture/semantic')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, CARGO_NET_OFFLINE='true')
    for name, flags, expected in [('core', [], {'macro', 'build'}),
                                 ('all-test', ['--all-features', '--cfg-test'], {'macro', 'build', 'feature', 'test'})]:
        command = ['cargo', 'modules', 'dependencies', '--lib', '--manifest-path',
                   str(ROOT / 'tools/architecture-fixtures/semantic/Cargo.toml'), *flags]
        result = subprocess.run(command, env=env, text=True, capture_output=True, check=True)
        (args.output / f'{name}.dot').write_text(result.stdout)
        (args.output / f'{name}.log').write_text(result.stderr)
        check(result.stdout, expected)
        print(f'{name}: expected uses edges verified')

if __name__ == '__main__':
    main()
