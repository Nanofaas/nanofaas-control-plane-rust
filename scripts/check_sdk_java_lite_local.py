#!/usr/bin/env python3
"""Check warm HTTP dispatch and replay against the built original Java Lite SDK."""
import argparse
import json
from pathlib import Path

from sdk_process_check import verify_sdk


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', type=Path, required=True)
    parser.add_argument('--java', type=Path, required=True)
    parser.add_argument('--classpath', required=True)
    parser.add_argument('--binary-envelope', action='store_true')
    parser.add_argument('--callbacks', action='store_true',
                        help='Test a legacy SDK that still sends callbacks')
    args = parser.parse_args()
    java = args.java.absolute()

    def function_process(port):
        command = [str(java), '-cp', args.classpath, 'JavaLiteSdkFunction']
        return command, {'PORT': str(port)}

    results = verify_sdk(args.server_binary.resolve(strict=True), 'java-lite', function_process,
                             callbacks=args.callbacks, retries=True, idempotency=True, verifies_metadata=True,
                             binary_envelope=args.binary_envelope)
    print(json.dumps(results, indent=2))
