"""Drive a single-node V2 epoch against the mounted manual preview."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
from http.client import HTTPConnection
from pathlib import Path
from time import monotonic, sleep
import hashlib
import json
import sys

from check_managed_word_stats import wait_for_health

host, image, mode = sys.argv[1:]
here = Path(__file__).resolve().parents[1]
base = "/v1/admin/offload/one-shot"
function = "one-shot-workload"
payload = {"iterations": 0, "working_set_bytes": 0, "seed": 42}


def document(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def digest(body):
    return "sha256:" + hashlib.sha256(body).hexdigest()


def stamp(value):
    return value.isoformat().replace("+00:00", "Z")


def request(method, path, status, obj=None, headers=None):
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


wait_for_health(host)
request("POST", "/v1/functions", 201, {
    "name": function, "image": image, "executionMode": "DEPLOYMENT",
    "runtimeMode": "HTTP", "concurrency": 8, "maxRetries": 0, "timeoutMs": 3000,
    "env": {"FUNCTION_HANDLER": function, "NANOFAAS_ONE_SHOT_PROFILE": "true",
            "NANOFAAS_MAX_CONCURRENT_HANDLERS": "1"},
    "resources": {"requests": {"cpu": 1, "memoryMiB": 32},
                  "limits": {"cpu": 1, "memoryMiB": 32}},
    "scalingConfig": {"concurrencyControl": {"mode": "STATIC_PER_POD", "targetInFlightPerPod": 1}},
})
status = request("GET", base + "/status", 200)
generation = status["catalogGenerations"][function]
now = datetime.now(timezone.utc)
assert request("PUT", base + "/clock-health", 200, {"offset": "PT0S", "measuredAt": stamp(now)})["healthy"]

profile = json.loads((here / "one-shot-service-profiles" / "profile.json").read_text())
profile["synthetic"] = True
profile["functions"][0].update(
    function=function, imageDigest=image, inputHash=digest(document(payload)),
    backend="container-local", memoryMiB=32,
)
request("PUT", base + "/profiles/profile", 200, profile,
        {"If-Match": "0", "X-Content-Sha256": digest(document(profile))})

settings = json.loads((here / "one-shot-settings" / "workflow-test-config.json").read_text())
settings.update(schemaVersion=2, sessionId="native-local", period="PT30S",
                anchor=stamp(now), leadTime="PT10S", preparationBudget="PT5S",
                maxOperationalFraction=0.5, memoryCapacityMiB=32, flowQuantum=0.1)
settings["scheduled"] = mode == "scheduled"
settings["negotiation"].update(auctionBudget="PT1S", maxAuctionFraction=0.25, maxRounds=2)
calibration = settings["functions"].pop("f")
calibration.update(generation=generation, imageDigest=image, inputHash=digest(document(payload)))
settings["functions"][function] = calibration
request("PUT", base + "/config", 200, settings, {"If-Match": "0"})

epoch = base + "/sessions/native-local/epochs/0"
if mode == "manual":
    negotiated = request("POST", epoch + "/prepare", 200, {
        "startsAt": stamp(now), "endsAt": stamp(now + timedelta(seconds=30)),
        "activationDelay": "PT10S",
    })
    print(f"prepare={negotiated['status']}", flush=True)
    assert negotiated["status"] == "NEGOTIATED", negotiated
    activated = request("POST", epoch + "/activate", 200)
    print(f"activate={activated['status']}", flush=True)
    assert activated["status"] == "PREPARED", activated
    assert activated["readyReplicas"][function] == 1, activated
else:
    armed = request("POST", base + "/sessions/native-local/start", 200,
                    {"firstEpoch": 0, "activationDelay": "PT10S"})
    assert armed == {"armed": True, "firstEpoch": 0, "schemaVersion": 2, "sessionId": "native-local"}, armed
    deadline = monotonic() + 16
    while True:
        status = request("GET", base + "/status", 200)
        if status["state"] == "PREPARED":
            assert status["activePlan"]["epoch"] == 0, status
            break
        assert status["state"] != "FAILED" and monotonic() < deadline, status
        sleep(0.1)
    print("scheduled=PREPARED", flush=True)
result = request("POST", f"/v1/functions/{function}:invoke", 200, {"input": payload})
assert result["output"] == 42, result
print(f"native one-shot invocation output={result['output']} execution={result['executionId']}", flush=True)
