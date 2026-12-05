#!/bin/sh
# Ordinary NanoFaaS deployment against a disposable Linux container runtime.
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
command -v awk >/dev/null
runtime_at() {
    if [ -n "$docker_host" ]; then
        env -u DOCKER_CONTEXT docker --host "$docker_host" "$@"
    else
        "$adapter" "$@"
    fi
}

fixture=$(mktemp -d /tmp/nanofaas-docker-product.XXXXXX)
suffix=$(basename "$fixture" | cut -d. -f2 | tr '[:upper:]' '[:lower:]')
function_name="echo-$suffix"
network="nanofaas-smoke-$suffix"
control_plane=
runtime_image=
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
    if [ -n "$runtime_image" ]; then
        # The generated label identifies even a stopped or detached replica.
        for replica in $(replicas -aq); do
            runtime_at rm -f "$replica" >/dev/null || code=1
        done
        runtime_at image rm "$runtime_image" >/dev/null || code=1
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
rustc --edition 2024 -O "$root/tests/fixtures/local-provider/docker-native-runtime.rs" \
    -o "$fixture/runtime"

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
install_binary "$fixture/runtime" fixture
runtime_image=$(tar -C "$fixture/rootfs" -cf - . |
    runtime_at import --change 'CMD ["/bin/fixture"]' -)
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
        control_plane=$(runtime_at run --network "$network" -d \
            --volume "$socket:/daemon.sock" --volume "$fixture/catalog:/data" \
            --env DOCKER_HOST=unix:///daemon.sock \
            "$product_image" /bin/nanofaas --listen 0.0.0.0:28080 --management-listen 0.0.0.0:28081 \
            --catalog-path /data/catalog.json \
            --nanofaas.container-local.runtime-adapter=docker-java \
            "--nanofaas.container-local.network-name=$network")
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

call_api() {
    expected=$1
    shift
    code=$(curl --noproxy '*' --silent --show-error --max-time 30 --output "$fixture/body" \
        --write-out '%{http_code}' "$@")
    if [ "$code" != "$expected" ]; then
        printf 'Expected HTTP %s, received %s\n' "$expected" "$code" >&2
        cat "$fixture/body" >&2
        return 1
    fi
    printf 'HTTP %s\n' "$code"
}


start_control_plane
spec=$(printf '{"name":"%s","image":"%s","executionMode":"DEPLOYMENT","maxRetries":0,"concurrency":1}' \
    "$function_name" "$runtime_image")
call_api 201 -H 'content-type: application/json' --data "$spec" "$api"
before=$(replicas -q)
test -n "$before"
call_api 200 -H 'content-type: application/json' --data '{"input":1}' "$api/$function_name:invoke"
grep -q '"from":"docker"' "$fixture/body"
stop_control_plane
control_plane=
start_control_plane
test "$(replicas -q)" = "$before"
call_api 200 -H 'content-type: application/json' --data '{"input":2}' "$api/$function_name:invoke"
grep -q '"from":"docker"' "$fixture/body"
call_api 204 -X DELETE "$api/$function_name"
test -z "$(replicas -aq)"
printf '%s\n' 'Container registration, dispatch, recovery and cleanup passed'
