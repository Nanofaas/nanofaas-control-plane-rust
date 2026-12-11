#!/bin/sh
# Exercise the packaged private preview with the original Rust SDK image.
set -eu

if [ "$#" -lt 3 ] || [ "$#" -gt 4 ]; then
    printf 'Usage: %s TEST_DOCKER_SOCKET CONTROL_PLANE_PACKAGE ONE_SHOT_WORKLOAD_ARCHIVE [manual|scheduled|mesh|mesh-forward|legacy|legacy-mesh-forward|legacy-scheduled]\n' "$0" >&2
    exit 2
fi
mode=${4:-manual}
case "$mode" in
    manual|scheduled|mesh|mesh-forward|legacy|legacy-mesh-forward|legacy-scheduled) ;;
    *) printf 'error: expected manual, scheduled, mesh, mesh-forward, legacy, legacy-mesh-forward or legacy-scheduled\n' >&2; exit 2 ;;
esac

socket=$(realpath "$1")
test -S "$socket"
package=$(realpath "$2")
workload=$(realpath "$3")
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
sandbox=$(mktemp -d)
# Use a single DNS label even when mktemp's suffix starts with a digit.
network=$(basename "$sandbox" | tr 'A-Z.' 'a-z-')
plane=
peer=

runtime() {
    env -u DOCKER_CONTEXT docker --host "unix://$socket" "$@"
}

cleanup() {
    result=$?
    for container in "$plane" "$peer"; do
        if [ -n "$container" ]; then
            if [ "$result" -ne 0 ]; then
                runtime logs "$container" >&2 || true
                runtime stop --time 5 "$container" >/dev/null 2>&1 || true
            fi
            runtime rm -f "$container" >/dev/null 2>&1 || true
        fi
    done
    if [ -n "${network_owned:-}" ]; then
        if [ "$result" -ne 0 ]; then
            for replica in $(runtime ps -aq --filter network="$network" --filter label=io.nanofaas.managed=true); do
                runtime rm -f "$replica" >/dev/null 2>&1 || true
            done
        fi
        runtime network rm "$network" >/dev/null 2>&1 || true
    fi
    rmdir "$sandbox"
    exit "$result"
}
trap cleanup EXIT

control=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["image"]["id"])' "$package/package-report.json")
function_ids=$(python3 - "$workload" <<'PYTHON'
import hashlib
import json
import sys
import tarfile

with tarfile.open(sys.argv[1]) as archive:
    manifest, = json.load(archive.extractfile("manifest.json"))
    with archive.extractfile(manifest["Config"]) as config:
        config_id = "sha256:" + hashlib.file_digest(config, "sha256").hexdigest()
    print(config_id)

    # Docker's containerd image store can identify the image by its OCI
    # manifest digest. Accept only manifests describing this same config.
    if "index.json" in archive.getnames():
        index = json.load(archive.extractfile("index.json"))
        for descriptor in index["manifests"]:
            if descriptor["mediaType"] != "application/vnd.oci.image.manifest.v1+json":
                continue
            digest = descriptor["digest"]
            with archive.extractfile("blobs/" + digest.replace(":", "/")) as data:
                if json.load(data)["config"]["digest"] == config_id:
                    print(digest)
PYTHON
)
runtime load -i "$package/nanofaas-control-plane-image.tar"
runtime load -i "$workload"
function=
for candidate in $function_ids; do
    if function=$(runtime image inspect --format '{{.Id}}' "$candidate" 2>/dev/null); then
        break
    fi
done
if [ -z "$function" ]; then
    printf '%s\n' 'error: loaded one-shot workload image ID was not found' >&2
    exit 1
fi
runtime network create "$network" >/dev/null
network_owned=true
start() {
    id=$1
    seed=$2
    name="$id-$network"
    set --
    if [ "$mode" = mesh-forward ] || [ "$mode" = legacy-mesh-forward ]; then
        set -- --nanofaas.forecasting.provider=oracle
    fi
    runtime run -d --name "$name" --network "$network" --read-only \
        --mount "type=bind,source=$socket,target=/daemon.sock" \
        --env DOCKER_HOST=unix:///daemon.sock "$control" --experimental-in-memory \
        --listen 0.0.0.0:28080 --management-listen 0.0.0.0:28081 \
        --nanofaas.container-local.runtime-adapter=docker-java \
        --nanofaas.container-local.namespace="$id" \
        --nanofaas.container-local.network-name="$network" \
        --nanofaas.p2p.enabled=true --nanofaas.p2p.external-host="$name" \
        --nanofaas.p2p.admin.enabled=true --nanofaas.p2p.port=7946 \
        --nanofaas.p2p.node-id="$id" --nanofaas.p2p.invocation-uri="http://$name:28080/" \
        --nanofaas.p2p.seeds="$seed" --nanofaas.p2p.ping-interval=250ms --nanofaas.p2p.ping-timeout=500ms \
        --nanofaas.forecasting.enabled=true --nanofaas.forecasting.node-id="$id" \
        --nanofaas.forecasting.window=1s --nanofaas.forecasting.max-age=5m \
        --nanofaas.offload.one-shot.enabled=true --nanofaas.offload.one-shot.peer-timeout=500ms \
        --nanofaas.offload.one-shot.preparation-budget=5s --nanofaas.offload.one-shot.drain-grace=0s \
        --nanofaas.offload.one-shot.clock-threshold=100ms --nanofaas.offload.one-shot.clock-max-age=5m \
        "$@"
}

address() {
    runtime inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"
}

probe="$root/tools/java-oracles/recipe-producer/check_managed_one_shot_v2.py"
if [ "$mode" = mesh ] || [ "$mode" = mesh-forward ] || [ "$mode" = legacy-mesh-forward ]; then
    plane=$(start edge-a "")
    peer=$(start edge-b "edge-a-$network:7946")
    python3 -B "$probe" "$function" "$mode" "$(address "$plane")" "$(address "$peer")"
    set -- "$plane" "$peer"
else
    plane=$(start edge "")
    python3 -B "$probe" "$function" "$mode" "$(address "$plane")"
    set -- "$plane"
fi
test -n "$(runtime ps -q --filter network="$network" --filter label=io.nanofaas.managed=true)"
runtime stop --time 5 "$@" >/dev/null
for container in "$@"; do
    test "$(runtime inspect --format '{{.State.ExitCode}}' "$container")" = 0
done
test -z "$(runtime ps -aq --filter network="$network" --filter label=io.nanofaas.managed=true)"
printf '%s\n' 'allManagedReplicasRemoved=true controlPlaneExit=0'
