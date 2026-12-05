#!/usr/bin/env python3
"""Check dispatch, callback and replay against a function built with the original Go SDK."""
import argparse
import json
from pathlib import Path

from check_sdk_python_local import verify_process


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', type=Path, required=True)
    parser.add_argument('--function-binary', type=Path, required=True)
    args = parser.parse_args()
    function = args.function_binary.resolve(strict=True)

    def function_process(port):
        return [str(function)], {'PORT': str(port)}

    results = verify_process(args.server_binary.resolve(strict=True), 'go', function_process,
                             callbacks=True, retries=True, idempotency=True, verifies_metadata=True)
    print(json.dumps(results, indent=2))
