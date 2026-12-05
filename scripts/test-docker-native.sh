#!/bin/sh
# NanoFaaS deployment against a disposable Linux container runtime.
set -eu

if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    printf '%s\n' "Usage: $0 SOCKET_OR_DASH NANOFAAS_BINARY [CLI_ADAPTER]" >&2
    exit 2
fi
binary=$(realpath "$2")
adapter=
if [ "$#" -eq 3 ]; then
    adapter=$(realpath "$3")
    test -x "$adapter"
fi
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
socket=
docker_host=
if [ "$1" = - ]; then
    test -n "$adapter"
else
    socket=$(realpath "$1")
    test -S "$socket"
    docker_host="unix://$socket"
fi
test -x "$binary"
deploy_cli=${NANOFAAS_NATIVE_DEPLOY_CLI-}
if [ -n "$deploy_cli" ]; then
    deploy_cli=$(realpath "$deploy_cli")
    test -x "$deploy_cli"
    test -n "$adapter"
    test -n "${NANOFAAS_NATIVE_ONE_SHOT_BINARY-}"
    if [ -n "$docker_host" ]; then
        deploy_runtime=docker
    else
        deploy_runtime=podman
    fi
fi
command -v awk >/dev/null
workload=${NANOFAAS_NATIVE_ONE_SHOT_BINARY-}
if [ -n "$workload" ]; then
    workload=$(realpath "$workload")
    test -x "$workload"
    command -v python3 >/dev/null
fi
runtime_at() {
    if [ -n "$docker_host" ]; then
        env -u DOCKER_CONTEXT docker --host "$docker_host" "$@"
    else
        "$adapter" "$@"
    fi
}

fixture=$(mktemp -d "${TMPDIR:-/tmp}/nanofaas-docker-product.XXXXXX")
suffix=$(basename "$fixture" | cut -d. -f2 | tr '[:upper:]' '[:lower:]')
function_name="echo-$suffix"
network="nanofaas-smoke-$suffix"
plane_name="nanofaas-plane-$suffix"
control_plane=
runtime_image=
build_image=
product_image=
network_created=
replicas() {
    runtime_at ps "$@" --filter "label=io.nanofaas.managed=true" \
        --filter "label=io.nanofaas.function=$function_name"
}
stop_control_plane() {
    if [ -n "$adapter" ]; then
        kill "$control_plane"
        wait "$control_plane"
    else
        runtime_at stop --time 2 "$control_plane" >/dev/null &&
            runtime_at rm "$control_plane" >/dev/null
    fi
}
cleanup() {
    code=$?
    if [ -n "$control_plane" ]; then
        if [ -n "$adapter" ]; then
            if [ "$code" -ne 0 ]; then
                cat "$fixture/control-plane.log"
            fi
            if kill -0 "$control_plane" 2>/dev/null; then
                stop_control_plane || code=1
            fi
        else
            if [ "$code" -ne 0 ]; then
                runtime_at logs "$control_plane" || true
            fi
            runtime_at rm -f "$control_plane" >/dev/null || code=1
        fi
    fi
    if [ -n "$runtime_image$build_image" ]; then
        # The generated label identifies even a stopped or detached replica.
        for replica in $(replicas -aq); do
            runtime_at rm -f "$replica" >/dev/null || code=1
        done
    fi
    if [ -n "$runtime_image" ]; then
        runtime_at image rm "$runtime_image" >/dev/null || code=1
    fi
    if [ -n "$build_image" ] && runtime_at image inspect "$build_image" >/dev/null 2>&1; then
        runtime_at image rm "$build_image" >/dev/null || code=1
    fi
    if [ -n "$network_created" ]; then
        runtime_at network rm "$network" >/dev/null || code=1
    fi
    if [ -n "$product_image" ]; then
        runtime_at image rm "$product_image" >/dev/null || code=1
    fi
    rm -rf "$fixture"
    exit "$code"
}
trap cleanup EXIT

mkdir -p "$fixture/rootfs/bin" "$fixture/rootfs/etc/ssl/certs" "$fixture/catalog"
if [ -z "$workload" ]; then
    workload_binary="$fixture/runtime"
    rustc --edition 2024 -O "$root/tests/fixtures/local-provider/docker-native-runtime.rs" \
        -o "$workload_binary"
else
    workload_binary="$workload"
fi

install_binary() {
    from=$1
    to=$2
    cp "$from" "$fixture/rootfs/bin/$to"
    # Preserve the loader paths for Linux GNU binaries.
    ldd "$from" 2>/dev/null | awk '$2 == "=>" && $3 ~ /^\// {print $3}; $1 ~ /^\// {print $1}' |
        while IFS= read -r library; do
            mkdir -p "$fixture/rootfs$(dirname "$library")"
            cp -L "$library" "$fixture/rootfs$library"
        done
}

if [ -n "$docker_host" ]; then
    runtime_at version --format 'Docker Engine {{.Server.Version}} API {{.Server.APIVersion}}'
else
    runtime_at version
fi
install_binary "$workload_binary" fixture
if [ -z "$deploy_cli" ]; then
    runtime_image=$(tar -C "$fixture/rootfs" -cf - . |
        runtime_at import --change 'CMD ["/bin/fixture"]' -)
fi
if [ -z "$adapter" ]; then
    runtime_at network create "$network" >/dev/null
    network_created=1
    install_binary "$binary" nanofaas
    cp /etc/ssl/certs/ca-certificates.crt "$fixture/rootfs/etc/ssl/certs/"
    product_image=$(tar -C "$fixture/rootfs" -cf - . | runtime_at import -)
fi

start_control_plane() {
    if [ -n "$adapter" ]; then
        env -i PATH="$PATH" HOME="$HOME" XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR-}" \
            DOCKER_HOST="$docker_host" "$binary" \
            --listen 127.0.0.1:28080 --management-listen 127.0.0.1:28081 \
            --catalog-path "$fixture/catalog/catalog.json" \
            "--nanofaas.container-local.runtime-adapter=$adapter" \
            >>"$fixture/control-plane.log" 2>&1 &
        control_plane=$!
        ip=127.0.0.1
    else
        control_plane=$(runtime_at run --network "$network" --name "$plane_name" -d \
            --volume "$socket:/daemon.sock" --volume "$fixture/catalog:/data" \
            --env DOCKER_HOST=unix:///daemon.sock \
            "$product_image" /bin/nanofaas --listen 0.0.0.0:28080 --management-listen 0.0.0.0:28081 \
            --catalog-path /data/catalog.json \
            --nanofaas.container-local.runtime-adapter=docker-java \
            "--nanofaas.container-local.network-name=$network" \
            "--nanofaas.container-local.callback-url=http://$plane_name:28080/v1/internal/executions")
        ip=$(runtime_at inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$control_plane")
    fi
    api="http://$ip:28080/v1/functions"
    for attempt in $(seq 1 50); do
        if [ -n "$adapter" ]; then
            kill -0 "$control_plane"
        else
            test "$(runtime_at inspect --format '{{.State.Running}}' "$control_plane")" = true
        fi
        if curl --noproxy '*' --silent --fail --max-time 1 "http://$ip:28081/actuator/health" >/dev/null; then
            return
        fi
        sleep 0.1
    done
    return 1
}

request_api() {
    code=$(curl --noproxy '*' --silent --show-error --max-time 30 --output "$fixture/body" \
        --write-out '%{http_code}' "$@")
}

call_api() {
    expected=$1
    shift
    request_api "$@"
    if [ "$code" != "$expected" ]; then
        printf 'Expected HTTP %s, received %s\n' "$expected" "$code" >&2
        cat "$fixture/body" >&2
        return 1
    fi
    printf 'HTTP %s\n' "$code"
}


invoke_fixture() {
    seed=$1
    if [ -z "$workload" ]; then
        call_api 200 -H 'content-type: application/json' --data "{\"input\":$seed}" \
            "$api/$function_name:invoke"
        grep -q '"from":"docker"' "$fixture/body"
        return
    fi

    input=$(printf '{"input":{"iterations":0,"working_set_bytes":0,"seed":%s}}' "$seed")
    for attempt in $(seq 1 50); do
        request_api -H 'content-type: application/json' --data "$input" "$api/$function_name:invoke"
        if [ "$code" = 200 ]; then
            break
        fi
        if [ "$code" != 503 ] || ! python3 -c '
import json, sys
with open(sys.argv[1]) as f:
    assert json.load(f)["error"]["code"] == "RUNTIME_HANDLER_SATURATED"
' "$fixture/body"; then
            break
        fi
        # The SDK exposes release before the control plane observes it.
        sleep 0.1
    done
    if [ "$code" != 200 ]; then
        printf 'Expected a completed one-shot invocation, received HTTP %s\n' "$code" >&2
        cat "$fixture/body" >&2
        return 1
    fi
    printf 'HTTP %s\n' "$code"
    execution=$(python3 -c '
import json, sys
with open(sys.argv[1]) as f:
    result = json.load(f)
assert result["output"] == int(sys.argv[2]), result
print(result["executionId"])
' "$fixture/body" "$seed")
    if [ -n "$adapter" ]; then
        replica_endpoint=$(runtime_at port "$before" 8080/tcp)
    else
        replica_ip=$(runtime_at inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$before")
        replica_endpoint="$replica_ip:8080"
    fi
    for attempt in $(seq 1 50); do
        if curl --noproxy '*' --silent --fail --max-time 1 \
            "http://$replica_endpoint/runtime/executions/$execution" |
            python3 -c '
import json, sys
try:
    result = json.load(sys.stdin)
except ValueError:
    sys.exit(1)
sys.exit(not (result["state"] == "RELEASED" and result["handlerStarted"]))
'; then
            return
        fi
        sleep 0.1
    done
    printf 'No physical release receipt for execution %s\n' "$execution" >&2
    return 1
}

run_cli() {
    env -i PATH="$fixture/cli-bin:$PATH" HOME="$fixture" XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR-}" \
        DOCKER_HOST="$docker_host" DOCKER_CONFIG="${DOCKER_CONFIG-}" "$deploy_cli" --endpoint "http://$ip:28080" "$@"
}

verify_local_deploy() {
    image="localhost/nanofaas/cli:$suffix"
    if runtime_at image inspect "$image" >/dev/null 2>&1; then
        printf 'The temporary image tag already exists: %s\n' "$image" >&2
        return 1
    fi
    build_image=$image
    mkdir "$fixture/cli-bin" "$fixture/build"
    ln -s "$adapter" "$fixture/cli-bin/$deploy_runtime"
    mv "$fixture/rootfs" "$fixture/build/rootfs"
    cat > "$fixture/build/Containerfile" <<'CONTAINERFILE'
FROM scratch
COPY rootfs/ /
CMD ["/bin/fixture"]
CONTAINERFILE
    cat > "$fixture/deploy.yaml" <<YAML
name: $function_name
image: $build_image
executionMode: DEPLOYMENT
timeoutMs: 30000
concurrency: 1
scalingConfig:
  minReplicas: 1
  maxReplicas: 1
x-cli:
  build:
    context: build
    dockerfile: Containerfile
    push: false
YAML
    run_cli deploy -f "$fixture/deploy.yaml" --runtime "$deploy_runtime" --local-image
    runtime_at image inspect --format '{{.Id}}' "$build_image" > "$fixture/built-id"
    run_cli fn get "$function_name" > "$fixture/function.json"
    run_cli fn replicas get "$function_name" > "$fixture/replicas.json"
    run_cli invoke "$function_name" --data '{"iterations":0,"working_set_bytes":0,"seed":31}' > "$fixture/invoke.json"
    python3 - "$fixture" <<'PYTHON'
import json
from pathlib import Path
import sys

fixture = Path(sys.argv[1])
image_id = (fixture / "built-id").read_text().strip().removeprefix("sha256:")
function = json.loads((fixture / "function.json").read_text())
replicas = json.loads((fixture / "replicas.json").read_text())
invocation = json.loads((fixture / "invoke.json").read_text())
[record] = json.loads((fixture / "catalog/catalog.json").read_text())["functions"]
assert function["image"] == record["spec"]["image"] == f"sha256:{image_id}", function
assert replicas["desiredReplicas"] == replicas["readyReplicas"] == 1, replicas
assert invocation["status"] == "success" and invocation["output"] == 31, invocation
PYTHON
    run_cli fn delete "$function_name"
    test -z "$(replicas -aq)"
    printf 'Local %s deploy pinned the built image and ran the unchanged SDK\n' "$deploy_runtime"
}

start_control_plane
if [ -n "$deploy_cli" ]; then
    verify_local_deploy
    exit
fi
env_spec=
if [ -n "$workload" ]; then
    env_spec=',"runtimeMode":"HTTP","env":{"PORT":"8080","NANOFAAS_ONE_SHOT_PROFILE":"true","NANOFAAS_MAX_CONCURRENT_HANDLERS":"1"}'
fi
spec=$(printf '{"name":"%s","image":"%s","executionMode":"DEPLOYMENT","maxRetries":0,"concurrency":1%s}' \
    "$function_name" "$runtime_image" "$env_spec")
call_api 201 -H 'content-type: application/json' --data "$spec" "$api"
before=$(replicas -q)
test -n "$before"
invoke_fixture 1
if [ -n "$workload" ]; then
    invoke_fixture 2
fi
stop_control_plane
control_plane=
start_control_plane
test "$(replicas -q)" = "$before"
invoke_fixture 3
if [ -n "$workload" ]; then
    curl --noproxy '*' --silent --fail --max-time 2 "http://$replica_endpoint/metrics" |
        grep -Fx 'nanofaas_runtime_invocations_total{status="success"} 3'
fi
call_api 204 -X DELETE "$api/$function_name"
test -z "$(replicas -aq)"
printf '%s\n' 'Container registration, dispatch, recovery and cleanup passed'
