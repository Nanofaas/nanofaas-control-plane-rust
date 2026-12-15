"""Use NanoLab's local readiness and envelope parser against a Rust core binary."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess

from nanolab.plans._local_control_plane import API_PORT, ENDPOINT, MANAGEMENT_PORT, ready
from nanolab.tasks.http_function import parse_contract_response
from measure_local import start_upstream, stop_upstream
from sdk_process_check import child, request


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server-binary', type=Path, required=True)
    args = parser.parse_args()
    binary = args.server_binary.resolve(strict=True)
    command = [str(binary), '--experimental-in-memory', '--listen', f'127.0.0.1:{API_PORT}',
               '--management-listen', f'127.0.0.1:{MANAGEMENT_PORT}']
    environment = {'PATH': os.defpath, 'LANG': 'C'}
    if ready():
        raise AssertionError('The test network already has a ready control plane')
    payload = {'probe': 'nanolab'}
    with ExitStack() as stack:
        upstream = start_upstream(payload, payload, 0)
        stack.callback(stop_upstream, upstream)
        stack.enter_context(child(command, environment, MANAGEMENT_PORT, '/actuator/health'))
        if not ready():
            raise AssertionError('The NanoLab health probe rejected the Rust control plane')
        name = 'nanolab-local-probe'
        status, response = request(API_PORT, 'POST', '/v1/functions', {
            'name': name, 'image': 'unused', 'executionMode': 'EXTERNAL', 'maxRetries': 0,
            'endpointUrl': f"http://127.0.0.1:{upstream['port']}/invoke",
        })
        if status != 201:
            raise AssertionError((status, response))
        wire = subprocess.run(
            ['curl', '-isS', '-H', 'Content-Type: application/json',
             '--data', json.dumps({'input': payload}), f'{ENDPOINT}/v1/functions/{name}:invoke'],
            text=True, capture_output=True, check=True, timeout=5,
            env=environment,
        ).stdout
        if upstream['requests'].value != 1 or upstream['invalid'].value:
            raise AssertionError('Expected exactly one valid HTTP dispatch')
        status, headers, response = parse_contract_response(name, wire)
        if (status != 200 or headers.get('content-type', '').split(';', 1)[0] != 'application/json'
                or response.get('status') != 'success' or response.get('output') != payload):
            raise AssertionError((status, headers, response))
    print('nanolabReadiness=true functionStatus=200 apiStatus=success payloadPreserved=true')
