#!/usr/bin/env python3
"""Check warm HTTP dispatch and replay against the built original JavaScript SDK."""
import argparse
import json
from pathlib import Path

from sdk_process_check import verify_sdk


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', type=Path, required=True)
    parser.add_argument('--node', type=Path, required=True)
    parser.add_argument('--sdk-root', type=Path, required=True)
    parser.add_argument('--callbacks', action='store_true',
                        help='Test a legacy SDK that still sends callbacks')
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    fixture = root / 'tests' / 'fixtures' / 'sdk_function_javascript.mjs'
    sdk_entry = (args.sdk_root / 'dist' / 'index.js').resolve(strict=True)
    node = args.node.absolute()

    def function_process(port):
        return [str(node), str(fixture), str(sdk_entry)], {'PORT': str(port)}

    results = verify_sdk(args.server_binary.resolve(strict=True), 'javascript', function_process,
                             callbacks=args.callbacks, retries=True, idempotency=True, verifies_metadata=True)
    print(json.dumps(results, indent=2))
