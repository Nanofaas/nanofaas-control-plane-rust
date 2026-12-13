#!/usr/bin/env python3
"""Advisory syntax metrics, with parser-gap fixtures; no complexity score gate."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]

def parse_errors(binary, path):
    result = subprocess.run([binary, '-p', str(path), '-C', 'ERROR'], text=True, capture_output=True, check=True)
    match = re.search(r'Found nodes: ([\d,]+)', result.stdout)
    if not match:
        raise RuntimeError('missing parser diagnostic count')
    return int(match[1].replace(',', ''))

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', default='rust-code-analysis-cli')
    parser.add_argument('--output', type=Path, default=ROOT / 'target/architecture/complexity')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    fixtures = ROOT / 'tools/architecture-fixtures/syntax'
    for name, expected in [('valid.rs', 0), ('let-chain.rs', 0), ('invalid.rs', 1)]:
        observed = parse_errors(args.binary, fixtures / name)
        if observed != expected:
            raise RuntimeError(f'parser fixture {name}: expected {expected}, found {observed}')
    source = ROOT / 'platform/control-plane/app/src'
    errors = parse_errors(args.binary, source)
    report = {
        'status': 'incomplete' if errors else 'advisory',
        'parser_error_nodes': errors,
        'scope': 'control-plane/src syntax, all cfg branches and inline tests; no macro expansion or build-generated code; no integration/support files outside src',
    }
    if errors:
        report['files_with_parser_errors'] = [
            {'file': path.relative_to(ROOT).as_posix(), 'error_nodes': count}
            for path in sorted(source.rglob('*.rs'))
            if (count := parse_errors(args.binary, path))
        ]
    else:
        # Use relative paths for stable output and report names on any machine.
        with tempfile.TemporaryDirectory(prefix='raw-', dir=args.output) as directory:
            raw = Path(directory)
            subprocess.run([args.binary, '-p', 'platform/control-plane/app/src', '-m', '-O', 'json',
                            '-o', str(raw), '--warning'], cwd=ROOT, check=True)
            rows = []
            def visit(space, file):
                if space['kind'] == 'function':
                    m = space['metrics']
                    rows.append({'file': file, 'name': space['name'], 'line': space['start_line'],
                                 'cyclomatic': m['cyclomatic']['sum'], 'cognitive': m['cognitive']['sum']})
                for child in space.get('spaces', []):
                    visit(child, file)
            files = sorted(raw.rglob('*.json'))
            for file in files:
                data = json.loads(file.read_text())
                visit(data, data['name'])
        if not rows:
            raise RuntimeError('empty metrics result')
        report.update(
            source_files=len(files),
            functions=len(rows),
            highest_cognitive=sorted(rows, key=lambda x: x['cognitive'], reverse=True)[:15],
        )

    (args.output / 'summary.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))
    if errors:
        raise SystemExit('parser errors: baseline is incomplete, inspect before using metrics')

if __name__ == '__main__':
    main()
