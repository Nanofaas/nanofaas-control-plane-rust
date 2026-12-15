#!/usr/bin/env python3
"""Compare two Linux core builds during persistent catalog mutations."""

import argparse
import json
from pathlib import Path
import statistics
import tempfile
import time

from measure_local import reserve_two_ports
from measure_support import sample_process
from sdk_process_check import child, request

FUNCTIONS, VALUE_BYTES, MUTATIONS = 400, 15000, 24


def catalog_fixture():
    functions = [
        {'spec': {'name': f'function-{n:04d}', 'image': 'unused', 'command': [],
                  'env': {'PADDING': 'a' * VALUE_BYTES}, 'concurrency': 1, 'queueSize': 5,
                  'timeoutMs': 1000, 'maxRetries': 0, 'executionMode': 'EXTERNAL',
                  'endpointUrl': 'http://127.0.0.1:1/invoke'}}
        for n in range(FUNCTIONS)
    ]
    return json.dumps({'schemaVersion': 1, 'functions': functions},
                      separators=(',', ':')).encode()


def measure(binary, catalog):
    api, management = reserve_two_ports()
    with tempfile.TemporaryDirectory(prefix='nanofaas-catalog-measure-') as scratch:
        path = Path(scratch) / 'functions.json'
        path.write_bytes(catalog)
        command = [binary, '--catalog-path', path, '--listen', f'127.0.0.1:{api}',
                   '--management-listen', f'127.0.0.1:{management}']
        with child(command, {'PATH': '/usr/bin:/bin', 'LANG': 'C'}, management, '/actuator/health') as process:
            idle = sample_process(process.pid)
            latencies_ms = []
            for index in range(MUTATIONS):
                concurrency = 2 + (index % 2)
                before = time.monotonic()
                status, response = request(api, 'PATCH', '/v1/functions/function-0000',
                                           {'concurrency': concurrency})
                latencies_ms.append((time.monotonic() - before) * 1000)
                if status != 200 or response['concurrency'] != concurrency:
                    raise RuntimeError(f'PATCH {index + 1} did not publish the mutation (HTTP {status})')
            retained = json.loads(path.read_bytes())['functions']
            if len(retained) != FUNCTIONS or retained[0]['spec']['concurrency'] != concurrency:
                raise RuntimeError('the acknowledged mutations did not persist')
            return {
                'binaryBytes': binary.stat().st_size,
                'idle': idle,
                'afterMutations': sample_process(process.pid),
                'patchMedianMillis': statistics.median(latencies_ms),
                'patchMaxMillis': max(latencies_ms),
            }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('baseline', type=Path)
    parser.add_argument('candidate', type=Path)
    args = parser.parse_args()
    catalog = catalog_fixture()
    print(json.dumps({'functions': FUNCTIONS, 'valueBytes': VALUE_BYTES,
                      'mutations': MUTATIONS, 'catalogBytes': len(catalog)}), flush=True)
    binaries = [('baseline', args.baseline.resolve()), ('candidate', args.candidate.resolve())]
    for trial in range(3):
        order = binaries if trial % 2 == 0 else reversed(binaries)
        for label, binary in order:
            print(json.dumps({'trial': trial + 1, 'build': label, **measure(binary, catalog)}), flush=True)


if __name__ == '__main__':
    main()
