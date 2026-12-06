"""Drive a V2 epoch against the mounted manual or scheduled preview."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from http.client import HTTPConnection
from pathlib import Path
from time import monotonic, sleep
import hashlib
import json
import sys

from check_managed_word_stats import wait_for_health

BASE = "/v1/admin/offload/one-shot"
FUNCTION = "one-shot-workload"
PAYLOAD = {"iterations": 0, "working_set_bytes": 0, "seed": 42}
SESSION = "native-local"
FIXTURES = Path(__file__).resolve().parents[1]


def document(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def digest(body):
    return "sha256:" + hashlib.sha256(body).hexdigest()


def stamp(value):
    return value.isoformat().replace("+00:00", "Z")


def request(host, method, path, status=200, obj=None, headers=None):
    raw = None if obj is None else document(obj)
    headers = {} if headers is None else dict(headers)
    if raw is not None:
        headers["Content-Type"] = "application/json"
    with closing(HTTPConnection(host, 28080, timeout=30)) as client:
        client.request(method, path, raw, headers)
        reply = client.getresponse()
        data = reply.read()
    assert reply.status == status, (method, path, reply.status, data.decode(errors="replace"))
    return json.loads(data) if data else None


def wait(check, timeout):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        value = check()
        if value:
            return value
        sleep(0.1)
    raise TimeoutError("local cluster condition not met")


def register(host, image):
    request(host, "POST", "/v1/functions", 201, {
        "name": FUNCTION, "image": image, "executionMode": "DEPLOYMENT",
        "runtimeMode": "HTTP", "concurrency": 8, "maxRetries": 0, "timeoutMs": 3000,
        "env": {"FUNCTION_HANDLER": FUNCTION, "NANOFAAS_ONE_SHOT_PROFILE": "true",
                "NANOFAAS_MAX_CONCURRENT_HANDLERS": "1"},
        "resources": {"requests": {"cpu": 1, "memoryMiB": 32},
                      "limits": {"cpu": 1, "memoryMiB": 32}},
        "scalingConfig": {"concurrencyControl": {"mode": "STATIC_PER_POD", "targetInFlightPerPod": 1}},
    })


def configure(host, image, mode, now):
    status = request(host, "GET", BASE + "/status")
    generation = status["catalogGenerations"][FUNCTION]
    assert request(host, "PUT", BASE + "/clock-health", obj={
        "offset": "PT0S", "measuredAt": stamp(now)
    })["healthy"]

    fingerprint = digest(document(PAYLOAD))
    profile = json.loads((FIXTURES / "one-shot-service-profiles/profile.json").read_text())
    profile["synthetic"] = True
    profile["functions"][0].update(
        function=FUNCTION, imageDigest=image, inputHash=fingerprint,
        backend="container-local", memoryMiB=32,
    )
    request(host, "PUT", BASE + "/profiles/profile", obj=profile,
            headers={"If-Match": "0", "X-Content-Sha256": digest(document(profile))})

    settings = json.loads((FIXTURES / "one-shot-settings/workflow-test-config.json").read_text())
    settings.update(schemaVersion=2, sessionId=SESSION, period="PT30S", anchor=stamp(now),
                    leadTime="PT10S", preparationBudget="PT5S", scheduled=mode != "manual",
                    maxOperationalFraction=0.5, memoryCapacityMiB=32, flowQuantum=0.1)
    settings["negotiation"].update(auctionBudget="PT1S", maxAuctionFraction=0.25, maxRounds=2)
    calibration = settings["functions"].pop("f")
    calibration.update(generation=generation, imageDigest=image, inputHash=fingerprint)
    settings["functions"][FUNCTION] = calibration
    request(host, "PUT", BASE + "/config", obj=settings, headers={"If-Match": "0"})


def activate_manually(host, now):
    epoch = BASE + f"/sessions/{SESSION}/epochs/0"
    negotiated = request(host, "POST", epoch + "/prepare", obj={
        "startsAt": stamp(now), "endsAt": stamp(now + timedelta(seconds=30)),
        "activationDelay": "PT10S",
    })
    assert negotiated["status"] == "NEGOTIATED", negotiated
    activated = request(host, "POST", epoch + "/activate")
    assert activated["status"] == "PREPARED", activated
    assert activated["readyReplicas"][FUNCTION] == 1, activated
    print("prepare=NEGOTIATED activate=PREPARED", flush=True)


def arm(host):
    status = request(host, "POST", BASE + f"/sessions/{SESSION}/start",
                     obj={"firstEpoch": 0, "activationDelay": "PT10S"})
    assert status == {"armed": True, "firstEpoch": 0, "schemaVersion": 2, "sessionId": SESSION}, status


def prepared(host):
    status = request(host, "GET", BASE + "/status")
    assert status["state"] != "FAILED", status
    return status if status["state"] == "PREPARED" else None


def main():
    image, mode, *hosts = sys.argv[1:]
    names = ("edge-a", "edge-b") if mode == "mesh" else ("edge",)
    nodes = dict(zip(names, hosts, strict=True))
    for host in hosts:
        wait_for_health(host)
        if mode == "mesh":
            wait(lambda: any(peer["active"] for peer in request(host, "GET", "/v1/admin/p2p/peers")), 10)
            wait(lambda: request(host, "GET", BASE + "/status")["peerEndpoints"], 10)
        register(host, image)
    now = datetime.now(timezone.utc)
    for host in hosts:
        configure(host, image, mode, now)

    if mode == "manual":
        activate_manually(hosts[0], now)
    else:
        with ThreadPoolExecutor(max_workers=len(hosts)) as workers:
            list(workers.map(arm, hosts))
        for host in hosts:
            status = wait(lambda: prepared(host), 18)
            assert status["activePlan"]["epoch"] == 0, status

    for name, host in nodes.items():
        keyed = {"Idempotency-Key": "one-shot-replay"}
        different_input = {"input": dict(PAYLOAD, seed=43)}
        rejected = request(host, "POST", f"/v1/functions/{FUNCTION}:invoke",
                           400, different_input, keyed)
        assert rejected["error"]["code"] == "INVALID_ONE_SHOT_INPUT", rejected
        first = request(host, "POST", f"/v1/functions/{FUNCTION}:invoke",
                        obj={"input": PAYLOAD}, headers=keyed)
        replay = request(host, "POST", f"/v1/functions/{FUNCTION}:invoke",
                         obj=different_input, headers=keyed)
        assert first["output"] == replay["output"] == 42, (first, replay)
        assert first["executionId"] == replay["executionId"], (first, replay)
        events = request(host, "GET", BASE + "/epochs/0/events")["entries"]
        assert [row["event"]["status"] for row in events] == ["NEGOTIATED", "PREPARED"], events
        print(f"{name} mode={mode} epoch=0 output=42 events=NEGOTIATED,PREPARED", flush=True)


if __name__ == "__main__":
    main()
