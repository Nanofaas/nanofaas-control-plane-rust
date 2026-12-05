"""Check original one-shot handlers and release receipts in a disposable Docker daemon."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
import subprocess
import time

from check_managed_word_stats import request, wait_for_health


def replica_address(function):
    containers = subprocess.check_output(
        ["docker", "ps", "-q", "--filter", f"label=io.nanofaas.function={function}"],
        text=True,
    ).splitlines()
    assert len(containers) == 1, (function, containers)
    address = subprocess.check_output(
        ["docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", containers[0]],
        text=True,
    ).strip()
    assert address, function
    return address


def invoke(host, function_path, payload):
    for _ in range(50):
        status, body = request(host, 28080, "POST", function_path + ":invoke", {"input": payload})
        if status != 503 or body.get("error", {}).get("code") != "RUNTIME_HANDLER_SATURATED":
            return status, body
        time.sleep(0.1)
    raise TimeoutError(f"physical slot did not become available for {function_path}")


def confirm_release(address, execution_id):
    for _ in range(50):
        status, receipt = request(address, 8080, "GET", f"/runtime/executions/{execution_id}")
        if status == 200 and receipt["state"] == "RELEASED" and receipt["handlerStarted"]:
            return
        time.sleep(0.1)
    raise TimeoutError(f"no release receipt for {execution_id}")


def check_function(host, image, function, cases):
    path = f"/v1/functions/{function}"
    status, body = request(host, 28080, "POST", "/v1/functions", {
        "name": function,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "runtimeMode": "HTTP",
        "maxRetries": 0,
        "concurrency": 1,
        "env": {
            "FUNCTION_HANDLER": function,
            "NANOFAAS_ONE_SHOT_PROFILE": "true",
            "NANOFAAS_MAX_CONCURRENT_HANDLERS": "1",
        },
    })
    assert status == 201, (function, status, body)
    address = replica_address(function)
    for payload, expected in cases:
        status, body = invoke(host, path, payload)
        assert status == 200 and body["status"] == "success" and body["output"] == expected, (function, status, body)
        confirm_release(address, body["executionId"])
    status, body = request(host, 28080, "DELETE", path)
    assert status == 204, (function, status, body)
    print(f"{function} vectors={len(cases)} receipts={len(cases)} delete=204", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host")
    parser.add_argument("image", help="Loaded immutable Docker image ID")
    parser.add_argument("vectors", type=Path, help="Original workload tests/vectors.json")
    args = parser.parse_args()

    inputs = defaultdict(list)
    for row in json.loads(args.vectors.read_text(encoding="utf-8")):
        inputs[row["function"]].append((row["input"], row["expected"]))
    inputs["one-shot-workload"].append(({"iterations": 0, "working_set_bytes": 0, "seed": 42}, 42))
    wait_for_health(args.host)
    for function, cases in inputs.items():
        check_function(args.host, args.image, function, cases)


if __name__ == "__main__":
    main()
