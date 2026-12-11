#!/usr/bin/env python3
"""Check warm HTTP dispatch and replay against a function built with the original Go SDK."""
import argparse
import json
from pathlib import Path

from sdk_process_check import verify_sdk


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', type=Path, required=True)
    parser.add_argument('--function-binary', type=Path, required=True)
    parser.add_argument('--callbacks', action='store_true',
                        help='Test a legacy SDK that still sends callbacks')
    args = parser.parse_args()
    function = args.function_binary.resolve(strict=True)

    def function_process(port):
        return [str(function)], {'PORT': str(port)}

    results = verify_sdk(args.server_binary.resolve(strict=True), 'go', function_process,
                             callbacks=args.callbacks, retries=True, idempotency=True, verifies_metadata=True)
    print(json.dumps(results, indent=2))
