#!/bin/sh
# Local runtime check for the executable produced by the core recipe.
#
# The image is built by scripts/package-control-plane-image.sh, the single
# builder used by both this smoke test and the packaging command. The smoke
# test loads the saved archive into the same disposable daemon and starts the
# exact packaged binary.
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

python3 -I - "$artifact" <<'PY'
import hashlib
import json
import pathlib
import sys

artifact = pathlib.Path(sys.argv[1])
manifest = json.loads((artifact / "artifact-manifest.json").read_text(encoding="utf-8"))
with (artifact / "nanofaas-control-plane").open("rb") as binary:
    digest = hashlib.file_digest(binary, "sha256").hexdigest()
if manifest["binarySha256"] != digest or manifest["effectiveModules"] != []:
    raise SystemExit("Expected a verified core artifact with no modules")
PY

runtime() {
    env -u DOCKER_CONTEXT docker --host "unix://$socket" "$@"
}

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)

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

# Reuse the packaging builder. It verifies the artifact, builds the rootfs,
# imports and saves the image, writes the package report and removes its own
# temporary image before publishing the output directory.
package_output="$fixture/package"
sh "$script_dir/package-control-plane-image.sh" "$socket" "$artifact" "$package_output"
archive="$package_output/nanofaas-control-plane-image.tar"
report="$package_output/package-report.json"
test -f "$archive"
test -f "$report"

loaded=$(runtime load -i "$archive" 2>&1)
image=$(printf '%s\n' "$loaded" | sed -n 's/^Loaded image ID: //p')
if [ -z "$image" ]; then
    printf 'error: docker load did not report an image ID\n%s\n' "$loaded" >&2
    exit 1
fi
reported_image=$(python3 -I - "$report" <<'PY'
import json
import sys

print(json.load(open(sys.argv[1], encoding="utf-8"))["image"]["id"])
PY
)
test "$image" = "$reported_image"

mkdir -p "$fixture/catalog"
runtime image inspect --format 'id={{.Id}} imageBytes={{.Size}}' "$image"
printf 'archiveBytes=%s\n' "$(stat -c %s "$archive")"
sha256sum "$archive"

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
