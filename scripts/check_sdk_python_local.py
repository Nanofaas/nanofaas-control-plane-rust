#!/usr/bin/env python3
"""Check real dispatch to the original Python SDK, imported without writing its tree."""
import argparse
import json
import os
from pathlib import Path

from sdk_process_check import verify_process


def verify(server_binary, python, sdk_root, *, callbacks=False, retries=False, idempotency=False):
    fixture_directory = Path(__file__).resolve().parents[1] / 'tests' / 'fixtures'

    def function_process(port):
        command = [str(python), '-B', '-m', 'uvicorn', 'nanofaas.runtime.app:app',
                   '--host', '127.0.0.1', '--port', str(port), '--no-access-log']
        environment = {
            'PYTHONDONTWRITEBYTECODE': '1',
            'PYTHONPATH': os.pathsep.join((str(fixture_directory), str(sdk_root / 'src'))),
            'HANDLER_MODULE': 'sdk_function_python',
        }
        return command, environment

    return verify_process(server_binary, 'python', function_process, callbacks=callbacks,
                          retries=retries, idempotency=idempotency)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', required=True, type=Path)
    parser.add_argument('--python', required=True, type=Path)
    parser.add_argument('--sdk-root', required=True, type=Path)
    parser.add_argument('--callbacks', action='store_true',
                        help='Require real SDK callback delivery, acknowledgment and attempt identity')
    parser.add_argument('--retries', action='store_true',
                        help='Fail the first dispatch locally and verify retry identity with the real SDK')
    parser.add_argument('--idempotency', action='store_true',
                        help='Replay each keyed result without another dispatch (requires --retries)')
    args = parser.parse_args()
    if args.idempotency and not args.retries:
        parser.error('--idempotency requires --retries')
    # Keep the venv interpreter path: resolving its symlink would bypass its dependencies.
    python = args.python.absolute()
    if not python.is_file():
        parser.error('Python interpreter does not exist')
    print(json.dumps(verify(args.server_binary.resolve(strict=True), python,
                            args.sdk_root.resolve(strict=True), callbacks=args.callbacks,
                            retries=args.retries, idempotency=args.idempotency), indent=2))
