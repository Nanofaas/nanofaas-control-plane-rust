"""Exercise the production autoscaler with loaded SDK images on a disposable container runtime."""

import argparse
import subprocess
import time

from check_managed_word_stats import request, wait_for_health


NAME = "autoscale-native"
FUNCTION = f"/v1/functions/{NAME}"
WORKLOAD = {"input": {"iterations": 0, "working_set_bytes": 0, "seed": 17}}


def containers(runtime):
    return set(subprocess.check_output(
        [runtime, "ps", "-aq", "--filter", f"label=io.nanofaas.function={NAME}"],
        text=True,
    ).splitlines())


def replica_counts(host):
    status, body = request(host, 28080, "GET", FUNCTION + "/replicas")
    assert status == 200, (status, body)
    return body["desiredReplicas"], body["readyReplicas"]


def invoke(host):
    status, body = request(host, 28080, "POST", FUNCTION + ":invoke", WORKLOAD)
    assert status == 200 and body["status"] == "success" and body["output"] == 17, (status, body)


def check(host, image, runtime):
    wait_for_health(host)
    status, body = request(host, 28080, "POST", "/v1/functions", {
        "name": NAME,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "runtimeMode": "HTTP",
        "maxRetries": 0,
        "concurrency": 8,
        "timeoutMs": 10000,
        "scalingConfig": {
            "strategy": "INTERNAL",
            "minReplicas": 0,
            "maxReplicas": 3,
            "metrics": [{"type": "rps", "target": "1"}],
        },
    })
    assert status == 201 and replica_counts(host) == (0, 0) and not containers(runtime), (status, body)
    invoke(host)
    assert containers(runtime)
    print("registeredAtZero=true firstWake=true", flush=True)

    for _ in range(50):
        invoke(host)
        if replica_counts(host) == (3, 3):
            break
        time.sleep(0.1)
    else:
        raise AssertionError(("never reached three live replicas", replica_counts(host), containers(runtime)))
    peak = containers(runtime)
    assert len(peak) == 3, peak
    print("readyAfterScaleUp=3", flush=True)

    started = time.monotonic()
    while replica_counts(host) != (0, 0) or containers(runtime):
        if time.monotonic() - started >= 78:
            raise AssertionError(("idle downscale did not remove replicas", replica_counts(host), containers(runtime)))
        time.sleep(0.25)
    print(f"desiredAfterIdle=0 removalAfterSeconds={time.monotonic() - started:.2f}", flush=True)

    invoke(host)
    restarted = containers(runtime)
    assert restarted and not restarted & peak, restarted
    print("secondWake=true recreatedContainer=true", flush=True)
    status, body = request(host, 28080, "DELETE", FUNCTION)
    assert status == 204 and not containers(runtime), (status, body, containers(runtime))
    print("delete=204", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host")
    parser.add_argument("image", help="Loaded immutable image ID for the one-shot workload")
    parser.add_argument("--runtime-executable", default="docker")
    args = parser.parse_args()
    check(args.host, args.image, args.runtime_executable)
