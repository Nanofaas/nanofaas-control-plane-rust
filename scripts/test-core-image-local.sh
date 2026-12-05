#!/bin/sh
# Local runtime check for the executable produced by the core recipe.
set -eu

if [ "$#" -ne 2 ]; then
    printf '%s\n' 'Usage: test-core-image-local.sh TEST_DOCKER_SOCKET ARTIFACT_DIRECTORY' >&2
    exit 2
fi
socket=$(realpath "$1")
artifact=$(realpath "$2")
test -S "$socket"
binary="$artifact/nanofaas-control-plane"
test -x "$binary"

python3 - "$artifact" <<'PY'
import hashlib
import json
import pathlib
import sys

artifact = pathlib.Path(sys.argv[1])
manifest = json.loads((artifact / "artifact-manifest.json").read_text())
with (artifact / "nanofaas-control-plane").open("rb") as binary:
    digest = hashlib.file_digest(binary, "sha256").hexdigest()
if manifest["binarySha256"] != digest or manifest["effectiveModules"] != []:
    raise SystemExit("Expected a verified core artifact with no modules")
PY

runtime() {
    env -u DOCKER_CONTEXT docker --host "unix://$socket" "$@"
}

fixture=$(mktemp -d "${TMPDIR:-/tmp}/nanofaas-core-image.XXXXXX")
image=
container=
cleanup() {
    status=$?
    if [ -n "$container" ]; then
        if [ "$status" -ne 0 ]; then
            runtime logs "$container" >&2 || true
        fi
        runtime rm -f "$container" >/dev/null || status=1
    fi
    if [ -n "$image" ]; then
        runtime image rm "$image" >/dev/null || status=1
    fi
    rm -rf "$fixture"
    exit "$status"
}
trap cleanup EXIT

mkdir -p "$fixture/rootfs/bin" "$fixture/rootfs/data" \
    "$fixture/rootfs/etc/ssl/certs" "$fixture/catalog"
cp "$binary" "$fixture/rootfs/bin/nanofaas"
cp /etc/ssl/certs/ca-certificates.crt "$fixture/rootfs/etc/ssl/certs/"
ldd "$binary" > "$fixture/libraries"
awk '$2 == "=>" && $3 ~ /^\// {print $3}; $1 ~ /^\// {print $1}' "$fixture/libraries" |
    while IFS= read -r library; do
        mkdir -p "$fixture/rootfs$(dirname "$library")"
        cp -L "$library" "$fixture/rootfs$library"
    done

tar -C "$fixture/rootfs" -cf "$fixture/rootfs.tar" .
image=$(runtime import --change 'ENTRYPOINT ["/bin/nanofaas"]' "$fixture/rootfs.tar")
runtime image inspect --format 'id={{.Id}} imageBytes={{.Size}}' "$image"
runtime save -o "$fixture/image.tar" "$image"
printf 'archiveBytes=%s\n' "$(stat -c %s "$fixture/image.tar")"
sha256sum "$fixture/image.tar"

runtime image rm "$image" >/dev/null
if runtime image inspect "$image" >/dev/null 2>&1; then
    printf '%s\n' 'Image still exists before archive load' >&2
    exit 1
fi
runtime load -i "$fixture/image.tar"
test "$(runtime image inspect --format '{{.Id}}' "$image")" = "$image"
printf '%s\n' 'imageAbsentBeforeLoad=true imageIdPreserved=true'

# The disposable daemon shares this test's private network namespace.
container=$(runtime run --network host --read-only --volume "$fixture/catalog:/data" -d "$image" \
    --listen 127.0.0.1:38080 --management-listen 127.0.0.1:38081 --catalog-path /data/catalog.json)
ready=no
for attempt in $(seq 1 50); do
    if curl --silent --fail --max-time 1 http://127.0.0.1:38081/actuator/health > "$fixture/health.json"; then
        ready=yes
        break
    fi
    test "$(runtime inspect --format '{{.State.Running}}' "$container")" = true
    sleep 0.1
done
test "$ready" = yes
test "$(cat "$fixture/health.json")" = '{"status":"UP"}'
curl --silent --show-error --fail --max-time 2 http://127.0.0.1:38080/v1/functions > "$fixture/functions.json"
test "$(cat "$fixture/functions.json")" = '[]'
runtime cp "$container:/bin/nanofaas" "$fixture/verified-binary"
cmp -s "$binary" "$fixture/verified-binary"
runtime stop --time 2 "$container" >/dev/null
test "$(runtime inspect --format '{{.State.ExitCode}}' "$container")" = 0
printf '%s\n' 'health=200 listFunctions=200 emptyCatalog=true exactBinary=true exit=0'
