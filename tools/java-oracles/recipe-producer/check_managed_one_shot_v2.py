"""Exercise the mounted one-shot API with the local SDK workload."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from http.client import HTTPConnection
from pathlib import Path
from time import monotonic, sleep
import hashlib
import json
import os
import sys

from check_managed_word_stats import wait_for_health

BASE = "/v1/admin/offload/one-shot"
FUNCTION = "one-shot-workload"
if os.environ.get("NANOFAAS_ONE_SHOT_JAVA_INPUT") == "1":
    # OneShotLocalClusterE2eTest.INPUT and compute() from nanofaas-functions 2585c385.
    PAYLOAD = {"iterations": 500000, "working_set_bytes": 4096, "seed": 7}
    EXPECTED_OUTPUT = 3141142004419441389
else:
    PAYLOAD = {"iterations": 0, "working_set_bytes": 0, "seed": 42}
    EXPECTED_OUTPUT = 42
SESSION = "native-local"
LEGACY_MODES = ("legacy", "legacy-mesh-forward", "legacy-scheduled")
LEGACY_PERIOD = timedelta(seconds=4)
FORWARD_MODES = ("mesh-forward", "legacy-mesh-forward")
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


def configure(name, host, image, mode, now):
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
                    leadTime="PT10S", preparationBudget="PT5S", scheduled=mode not in (*LEGACY_MODES, "manual"),
                    maxOperationalFraction=0.5, memoryCapacityMiB=32, flowQuantum=0.1)
    if mode in LEGACY_MODES:
        settings["schemaVersion"] = 1
        settings.pop("sessionId")
    settings["negotiation"].update(auctionBudget="PT1S", maxAuctionFraction=0.25, maxRounds=2)
    if mode == "legacy-scheduled":
        settings.update(period="PT4S", leadTime="PT3S", preparationBudget="PT2.2S",
                        anchor=stamp(now + timedelta(seconds=3)), maxOperationalFraction=0.9)
        settings["negotiation"].update(auctionBudget="PT0.2S", maxRounds=1)
    calibration = settings["functions"].pop("f")
    calibration.update(generation=generation, imageDigest=image, inputHash=fingerprint)
    if mode in FORWARD_MODES:
        forecast_start = now + timedelta(seconds=12) if mode == "legacy-mesh-forward" else now
        buyer = name == "edge-a"
        # At a one-request grid resolution, the buyer's only replica can
        # carry zero complete units. The seller can carry both forecast units.
        settings.update(memoryCapacityMiB=32 if buyer else 64, flowQuantum=1.0)
        calibration.update(utilization=0.5 if buyer else 1.0)
        request(host, "PUT", "/v1/admin/forecasting/trace", obj={
            "schemaVersion": 1,
            "nodeId": name,
            "revision": 1,
            "provider": "oracle",
            "producedAt": stamp(now),
            "entries": [{
                "function": FUNCTION,
                "generation": generation,
                "start": stamp(forecast_start),
                "end": stamp(forecast_start + timedelta(seconds=30)),
                "rate": 2.0 if buyer else 0.0,
                "unit": "requests/s",
            }],
        }, headers={"If-Match": "0"})
    settings["functions"][FUNCTION] = calibration
    request(host, "PUT", BASE + "/config", obj=settings, headers={"If-Match": "0"})
    return settings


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


def prepare_legacy_request(host, epoch, start, end, status=200):
    return request(host, "POST", BASE + f"/epochs/{epoch}/prepare", status, obj={
        "startsAt": stamp(start), "endsAt": stamp(end),
    })


def prepare_legacy(host, start, solo):
    end = start + timedelta(seconds=30)
    if solo:
        rejected = request(host, "POST", BASE + "/epochs/1/prepare", 400, obj={
            "startsAt": stamp(start), "endsAt": stamp(start + timedelta(seconds=12)),
        })
        assert rejected["error"] == "INVALID_ONE_SHOT_INPUT", rejected
    result = prepare_legacy_request(host, 0, start, end)
    assert result["status"] == "PREPARED" or (not solo and result["status"] == "DEGRADED"), result
    if solo:
        assert result["readyReplicas"][FUNCTION] == 1, result
    assert datetime.now(timezone.utc) < start, result
    status = request(host, "GET", BASE + "/status")
    assert not status.get("activePlan"), status
    status = wait(lambda: prepared(host, not solo), 16)
    assert datetime.now(timezone.utc) >= start, status
    assert status["activePlan"]["epoch"] == 0, status
    print("legacyPrepare=" + result["status"] +
          " inactiveBeforeWindow=true activeInsideWindow=true", flush=True)
    return result["diagnostics"]


def legacy_scheduled(host, settings):
    anchor = datetime.fromisoformat(settings["anchor"])
    automatic = dict(settings, scheduled=True)
    for epoch in range(20):
        if epoch == 19:
            rejected = request(host, "PUT", BASE + "/config", 400, obj=automatic,
                               headers={"If-Match": "1"})
            assert rejected["error"] == "INVALID_ONE_SHOT_INPUT", rejected
        start = anchor + epoch * LEGACY_PERIOD
        result = prepare_legacy_request(host, epoch, start, start + LEGACY_PERIOD)
        assert result["status"] == "PREPARED", result
        wait(lambda: prepared_epoch(host, epoch), 8)
    request(host, "PUT", BASE + "/config", obj=automatic, headers={"If-Match": "1"})
    start = anchor + 20 * LEGACY_PERIOD
    rejected = prepare_legacy_request(host, 20, start, start + LEGACY_PERIOD, 409)
    wait(lambda: prepared_epoch(host, 20), 8)
    response = request(host, "POST", f"/v1/functions/{FUNCTION}:invoke", obj={"input": PAYLOAD})
    assert response["output"] == EXPECTED_OUTPUT, response
    events = request(host, "GET", BASE + "/epochs/20/events")["entries"]
    assert [row["event"]["status"] for row in events] == ["PREPARED"], (events, rejected)
    print(f"legacy-scheduled rejectedAt19=true acceptedAt20=true epoch=20 output={EXPECTED_OUTPUT} events=PREPARED", flush=True)


def prepared_epoch(host, epoch):
    status = prepared(host)
    return status and status["activePlan"]["epoch"] == epoch


def arm(host):
    status = request(host, "POST", BASE + f"/sessions/{SESSION}/start",
                     obj={"firstEpoch": 0, "activationDelay": "PT10S"})
    assert status == {"armed": True, "firstEpoch": 0, "schemaVersion": 2, "sessionId": SESSION}, status


def prepared(host, accept_degraded=False):
    status = request(host, "GET", BASE + "/status")
    assert status["state"] != "FAILED", status
    ready = status["state"] == "PREPARED" or (
        accept_degraded and status["state"] == "DEGRADED"
    )
    return status if ready and status.get("activePlan") else None


def confirm_forwarding(nodes, mode, diagnostics):
    buyer, seller = nodes["edge-a"], nodes["edge-b"]
    buyer_status = prepared(buyer, True)
    seller_status = prepared(seller, True)
    buyer_plan = buyer_status["activePlan"]["functions"][FUNCTION]
    seller_plan = seller_status["activePlan"]["functions"][FUNCTION]
    assert buyer_plan["localRate"] == buyer_plan["cloudRate"] == 0, (buyer_plan, diagnostics)
    grant, = buyer_plan["outbound"]
    assert grant["sellerId"] == "edge-b" and grant["readyConfirmed"], grant
    assert any(inbound["id"] == grant["id"] and inbound["readyConfirmed"]
               for inbound in seller_plan["inbound"]), seller_plan
    response = request(buyer, "POST", f"/v1/functions/{FUNCTION}:invoke",
                       obj={"input": PAYLOAD})
    assert response["output"] == EXPECTED_OUTPUT, response
    terminal = response["headers"]["x-nanofaas-terminal-execution-id"]
    assert terminal != response["executionId"], response
    stored = request(seller, "GET", f"/v1/executions/{terminal}")
    assert stored["executionId"] == terminal and stored["status"] == "success", stored
    print(f"{mode} buyer=edge-a seller=edge-b readyAssignment=true "
          f"buyerState={buyer_status['state']} sellerState={seller_status['state']} "
          f"buyerLocalRate=0 buyerCloudRate=0 terminalOutput={EXPECTED_OUTPUT}", flush=True)


def main():
    image, mode, *hosts = sys.argv[1:]
    mesh = mode in (*FORWARD_MODES, "mesh")
    names = ("edge-a", "edge-b") if mesh else ("edge",)
    nodes = dict(zip(names, hosts, strict=True))
    for host in hosts:
        wait_for_health(host)
        if mesh:
            wait(lambda: any(peer["active"] for peer in request(host, "GET", "/v1/admin/p2p/peers")), 10)
            wait(lambda: request(host, "GET", BASE + "/status")["peerEndpoints"], 10)
        register(host, image)
    now = datetime.now(timezone.utc)
    settings_by_node = {name: configure(name, host, image, mode, now) for name, host in nodes.items()}

    if mode == "legacy-scheduled":
        legacy_scheduled(hosts[0], settings_by_node["edge"])
        return

    diagnostics = {}
    if mode in LEGACY_MODES:
        start = (now if mesh else datetime.now(timezone.utc)) + timedelta(seconds=12)
        with ThreadPoolExecutor(max_workers=len(hosts)) as workers:
            reports = workers.map(lambda host: prepare_legacy(host, start, not mesh), hosts)
            diagnostics = dict(zip(names, reports, strict=True))
    elif mode == "manual":
        activate_manually(hosts[0], now)
    else:
        with ThreadPoolExecutor(max_workers=len(hosts)) as workers:
            list(workers.map(arm, hosts))
        for host in hosts:
            status = wait(lambda: prepared(host, mode == "mesh-forward"), 18)
            assert status["activePlan"]["epoch"] == 0, status

    if mode in FORWARD_MODES:
        confirm_forwarding(nodes, mode, diagnostics)
        return

    for name, host in nodes.items():
        keyed = {"Idempotency-Key": "one-shot-replay"}
        different_input = {"input": dict(PAYLOAD, seed=43)}
        rejected = request(host, "POST", f"/v1/functions/{FUNCTION}:invoke",
                           400, different_input, keyed)
        assert rejected["error"] == "INVALID_ONE_SHOT_INPUT", rejected
        first = request(host, "POST", f"/v1/functions/{FUNCTION}:invoke",
                        obj={"input": PAYLOAD}, headers=keyed)
        replay = request(host, "POST", f"/v1/functions/{FUNCTION}:invoke",
                         obj=different_input, headers=keyed)
        assert first["output"] == replay["output"] == EXPECTED_OUTPUT, (first, replay)
        assert first["executionId"] == replay["executionId"], (first, replay)
        events = request(host, "GET", BASE + "/epochs/0/events")["entries"]
        expected = ["PREPARED"] if mode == "legacy" else ["NEGOTIATED", "PREPARED"]
        assert [row["event"]["status"] for row in events] == expected, events
        print(f"{name} mode={mode} epoch=0 output={EXPECTED_OUTPUT} events={','.join(expected)}", flush=True)


if __name__ == "__main__":
    main()
