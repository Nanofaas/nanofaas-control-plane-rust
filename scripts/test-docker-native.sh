#!/bin/sh
# Ordinary NanoFaaS deployment against a disposable Linux Docker Engine.
set -eu

if [ "$#" -ne 2 ]; then
    printf '%s\n' "Usage: $0 /path/to/docker.sock /path/to/nanofaas-control-plane" >&2
    exit 2
fi
socket=$(realpath "$1")
binary=$(realpath "$2")
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
test -S "$socket"
test -x "$binary"
command -v awk >/dev/null
docker_at() {
    env -u DOCKER_CONTEXT docker --host "unix://$socket" "$@"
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
    docker_at ps "$@" --filter "label=io.nanofaas.managed=true" \
        --filter "label=io.nanofaas.function=$function_name"
}
cleanup() {
    code=$?
    if [ -n "$control_plane" ]; then
        if [ "$code" -ne 0 ]; then
            docker_at logs "$control_plane" || true
        fi
        docker_at rm -f "$control_plane" >/dev/null || code=1
    fi
    if [ -n "$network_created" ]; then
        # Match the generated function label even if a failed replica stopped
        # before Docker attached it to the network.
        for replica in $(replicas -aq); do
            docker_at rm -f "$replica" >/dev/null || code=1
        done
        docker_at network rm "$network" >/dev/null || code=1
    fi
    if [ -n "$product_image" ]; then
        docker_at image rm "$product_image" >/dev/null || code=1
    fi
    if [ -n "$runtime_image" ]; then
        docker_at image rm "$runtime_image" >/dev/null || code=1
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

docker_at version --format 'Docker Engine {{.Server.Version}} API {{.Server.APIVersion}}'
docker_at network create "$network" >/dev/null
network_created=1
install_binary "$fixture/runtime" fixture
runtime_image=$(tar -C "$fixture/rootfs" -cf - . |
    docker_at import --change 'CMD ["/bin/fixture"]' -)
install_binary "$binary" nanofaas
cp /etc/ssl/certs/ca-certificates.crt "$fixture/rootfs/etc/ssl/certs/"
product_image=$(tar -C "$fixture/rootfs" -cf - . | docker_at import -)

start_control_plane() {
    control_plane=$(docker_at run --network "$network" -d \
        --volume "$socket:/daemon.sock" --volume "$fixture/catalog:/data" \
        --env DOCKER_HOST=unix:///daemon.sock \
        "$product_image" /bin/nanofaas --listen 0.0.0.0:28080 --management-listen 0.0.0.0:28081 \
        --catalog-path /data/catalog.json \
        --nanofaas.container-local.runtime-adapter=docker-java \
        "--nanofaas.container-local.network-name=$network")
    ip=$(docker_at inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$control_plane")
    api="http://$ip:28080/v1/functions"
    for attempt in $(seq 1 50); do
        if curl --noproxy '*' --silent --fail --max-time 1 "http://$ip:28081/actuator/health" >/dev/null; then
            return
        fi
        test "$(docker_at inspect --format '{{.State.Running}}' "$control_plane")" = true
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
docker_at stop --time 2 "$control_plane" >/dev/null
docker_at rm "$control_plane" >/dev/null
control_plane=
start_control_plane
test "$(replicas -q)" = "$before"
call_api 200 -H 'content-type: application/json' --data '{"input":2}' "$api/$function_name:invoke"
grep -q '"from":"docker"' "$fixture/body"
call_api 204 -X DELETE "$api/$function_name"
test -z "$(replicas -aq)"
printf '%s\n' 'Docker registration, dispatch, recovery and cleanup passed'
