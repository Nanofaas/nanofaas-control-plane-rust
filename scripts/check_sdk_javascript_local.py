#!/usr/bin/env python3
"""Check dispatch, callback and replay against the built original JavaScript SDK."""
import argparse
import json
from pathlib import Path

from check_sdk_python_local import verify_process


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', type=Path, required=True)
    parser.add_argument('--node', type=Path, required=True)
    parser.add_argument('--sdk-root', type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    fixture = root / 'tests' / 'fixtures' / 'sdk_function_javascript.mjs'
    sdk_entry = (args.sdk_root / 'dist' / 'index.js').resolve(strict=True)
    node = args.node.absolute()

    def function_process(port):
        return [str(node), str(fixture), str(sdk_entry)], {'PORT': str(port)}

    results = verify_process(args.server_binary.resolve(strict=True), 'javascript', function_process,
                             callbacks=True, retries=True, idempotency=True, verifies_metadata=True)
    print(json.dumps(results, indent=2))
