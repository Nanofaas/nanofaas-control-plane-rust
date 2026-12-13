#!/usr/bin/env python3
"""Compare native cancellation, SIGCHLD registration, and owned wait cleanup."""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--attempts', type=int, default=3)
    args = parser.parse_args()
    assert args.attempts > 0
    bundle = Path(__file__).resolve().parent
    root = bundle.parent.parent
    examples = root / 'platform/control-plane/app/examples'
    created = not examples.exists()
    examples.mkdir(exist_ok=True)
    source = None
    try:
        with tempfile.NamedTemporaryFile(dir=examples, prefix='exec_reap_probe_',
                                         suffix='.rs', delete=False) as output:
            source = Path(output.name)
            output.write((bundle / 'reap-race.rs').read_bytes())
        command = ['cargo', 'run', '-p', 'nanofaas-control-plane', '--locked',
                   '--offline', '--features', 'tokio/process', '--example', source.stem]
        results = {}
        for mode, flags in [('native', []), ('signal', ['--signal']),
                            ('owned', ['--owned-cleanup'])]:
            failures = 0
            for _ in range(args.attempts):
                result = subprocess.run(command + ['--', *flags], cwd=root,
                                        capture_output=True, timeout=300)
                if result.returncode:
                    assert b'direct child was not reaped' in result.stderr, result.stderr
                    assert b'State:\tZ (zombie)' in result.stderr, result.stderr
                    failures += 1
            results[mode] = {'attempts': args.attempts, 'unreaped': failures}
        print(json.dumps(results))
        assert results['owned']['unreaped'] == 0, 'owned cleanup failed'
        assert results['native']['unreaped'] > 0, (
            'native race not reproduced; timing or resolved Tokio may differ')
        assert results['signal']['unreaped'] > 0, (
            'signal control not reproduced; investigate before claiming equivalence')
    finally:
        if source is not None:
            source.unlink(missing_ok=True)
        if created:
            try:
                examples.rmdir()
            except OSError:
                pass


if __name__ == '__main__':
    main()
