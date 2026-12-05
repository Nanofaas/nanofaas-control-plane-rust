#!/usr/bin/env python3
"""Check real control-plane dispatch to an unchanged Rust SDK function.

Build tests/fixtures/sdk_function.rs against the existing SDK separately, then
supply both binary paths. No files in the SDK checkout are written.
"""
import argparse
import json
from pathlib import Path

from sdk_process_check import child, request, verify_process


def verify(server_binary, function_binary, *, callbacks=False, retries=False, idempotency=False):
    def function_process(port):
        return [str(function_binary)], {'PORT': str(port)}

    return verify_process(server_binary, 'rust', function_process, callbacks=callbacks,
                          retries=retries, idempotency=idempotency, verifies_metadata=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', type=Path, required=True)
    parser.add_argument('--function-binary', type=Path, required=True)
    parser.add_argument('--callbacks', action='store_true')
    parser.add_argument('--retries', action='store_true')
    parser.add_argument('--idempotency', action='store_true')
    args = parser.parse_args()
    if args.idempotency and not args.retries:
        parser.error('--idempotency requires --retries')
    print(json.dumps(verify(args.server_binary.resolve(strict=True),
                            args.function_binary.resolve(strict=True), callbacks=args.callbacks,
                            retries=args.retries, idempotency=args.idempotency), indent=2))
