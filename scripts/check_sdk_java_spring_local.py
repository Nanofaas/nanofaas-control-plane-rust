#!/usr/bin/env python3
"""Check dispatch, callback and replay against the built original Java Spring SDK."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from sdk_process_check import verify_process


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', type=Path, required=True)
    parser.add_argument('--java', type=Path, required=True)
    parser.add_argument('--classpath', required=True)
    parser.add_argument('--binary-envelope', action='store_true')
    args = parser.parse_args()
    java = args.java.absolute()

    with TemporaryDirectory(prefix='nanofaas-sdk-spring-') as scratch:
        def function_process(port):
            command = [str(java), f'-Djava.io.tmpdir={scratch}', '-cp', args.classpath,
                       'local.nanofaas.fixture.JavaSpringSdkFunction',
                       '--server.address=127.0.0.1', f'--server.port={port}']
            return command, {}

        results = verify_process(args.server_binary.resolve(strict=True), 'java-spring',
                                 function_process, callbacks=True, retries=True,
                                 idempotency=True, verifies_metadata=True,
                                 binary_envelope=args.binary_envelope)
    print(json.dumps(results, indent=2))
