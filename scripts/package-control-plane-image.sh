#!/bin/sh
# Package a validated xtask control-plane artifact as a local Docker image
# archive plus a compact machine-readable package report.
#
# Usage:
#   package-control-plane-image.sh TEST_DOCKER_SOCKET ARTIFACT_DIRECTORY OUTPUT_DIRECTORY
#
# TEST_DOCKER_SOCKET is the unix socket of a disposable/local Docker daemon.
# ARTIFACT_DIRECTORY is an xtask build or recipe-assemble output containing
# nanofaas-control-plane and artifact-manifest.json.
# OUTPUT_DIRECTORY must not exist. It is published atomically under its parent
# with:
#   nanofaas-control-plane-image.tar  (docker save format)
#   package-report.json
#
# This is a local packaging command. It does not push, publish, tag for
# deployment, build multiple platforms or claim NanoLab/registry compatibility.
# The report is not NanoLab distribution.json.
set -eu

if [ "$#" -ne 3 ]; then
    printf 'Usage: %s TEST_DOCKER_SOCKET ARTIFACT_DIRECTORY OUTPUT_DIRECTORY\n' "$0" >&2
    exit 2
fi

socket_arg=$1
artifact_arg=$2
output_arg=$3

# Resolve the artifact before preparing the private copy for verification.
artifact=$(realpath "$artifact_arg")
test -d "$artifact"
binary="$artifact/nanofaas-control-plane"
manifest="$artifact/artifact-manifest.json"
test -f "$binary"
test -x "$binary"
test -f "$manifest"

# The destination must be a new directory under an existing parent. Resolve the
# parent so the staging directory and the final rename are on one filesystem.
output_parent=$(realpath "$(dirname -- "$output_arg")")
output_name=$(basename -- "$output_arg")
if [ -z "$output_name" ] || [ "$output_name" = "." ] || [ "$output_name" = ".." ]; then
    printf 'error: OUTPUT_DIRECTORY must name a new directory\n' >&2
    exit 2
fi
output="$output_parent/$output_name"
if [ -e "$output" ] || [ -L "$output" ]; then
    printf 'error: output %s already exists; refusing to overwrite\n' "$output" >&2
    exit 1
fi

runtime() {
    env -u DOCKER_CONTEXT docker --host "unix://$socket" "$@"
}

fixture=
staging=
image=
run_token=
cleanup() {
    status=$?
    if [ -n "$image" ]; then
        # Remove only an image that carries this run's unique label. An
        # identical rootfs can deduplicate onto an image that already existed,
        # so the label is the ownership proof.
        current_label=$(runtime image inspect \
            --format '{{index .Config.Labels "nanofaas.package.run"}}' \
            "$image" 2>/dev/null || true)
        if [ "$current_label" = "$run_token" ]; then
            runtime image rm "$image" >/dev/null 2>&1 || status=1
        fi
    fi
    if [ -n "$staging" ] && [ -e "$staging" ]; then
        rm -rf "$staging"
    fi
    if [ -n "$fixture" ]; then
        rm -rf "$fixture"
    fi
    exit "$status"
}
trap cleanup EXIT

# Hash the private copy that will go into the archive. The source path can
# change after the copy without changing the bytes we authenticate.
fixture=$(mktemp -d "${TMPDIR:-/tmp}/nanofaas-package-image.XXXXXX")
mkdir -p "$fixture/rootfs/bin"
cp "$binary" "$fixture/rootfs/bin/nanofaas"
binary="$fixture/rootfs/bin/nanofaas"

# Validate the artifact manifest and the executable hash before touching
# Docker. The identity printed here is copied into the package report; no
# environment variable, socket path, output path or host detail is included.
identity=$(
    python3 -I - "$artifact" "$binary" <<'PY'
import hashlib
import json
import pathlib
import re
import sys

artifact = pathlib.Path(sys.argv[1])
binary = pathlib.Path(sys.argv[2])

def fail(message):
    raise SystemExit("error: " + message)

try:
    manifest = json.loads((artifact / "artifact-manifest.json").read_text(encoding="utf-8"))
except (OSError, ValueError) as error:
    fail("cannot read artifact-manifest.json: " + str(error))

if not isinstance(manifest, dict):
    fail("artifact-manifest.json must be a JSON object")
if manifest.get("schemaVersion") != 1:
    fail("unsupported artifact manifest schemaVersion")
requested = manifest.get("requestedModules")
effective = manifest.get("effectiveModules")
for name, value in (("requestedModules", requested), ("effectiveModules", effective)):
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        fail(name + " must be a list of strings")
if requested != effective:
    fail("requestedModules and effectiveModules must match")
if len(set(effective)) != len(effective):
    fail("effectiveModules contains duplicates")
source_commit = manifest.get("sourceCommit")
if not isinstance(source_commit, str) or not re.fullmatch(r"[0-9a-f]{40}", source_commit):
    fail("sourceCommit must be a full 40-character lowercase SHA")
lockfile = manifest.get("lockfileSha256")
if not isinstance(lockfile, str) or not re.fullmatch(r"[0-9a-f]{64}", lockfile):
    fail("lockfileSha256 must be a 64-character lowercase SHA-256")
profile = manifest.get("profile")
if profile not in ("release", "dev"):
    fail("profile must be release or dev")
target = manifest.get("target")
if not isinstance(target, str) or not target:
    fail("target must be a non-empty string")
rustc_version = manifest.get("rustcVersion")
if not isinstance(rustc_version, str) or not rustc_version:
    fail("rustcVersion must be a non-empty string")
tls = manifest.get("tls")
if tls not in ("rustls", "none"):
    fail("tls must be rustls or none")
declared = manifest.get("binarySha256")
if not isinstance(declared, str) or not re.fullmatch(r"[0-9a-f]{64}", declared):
    fail("binarySha256 must be a 64-character lowercase SHA-256")
try:
    with binary.open("rb") as handle:
        digest = hashlib.file_digest(handle, "sha256").hexdigest()
except OSError as error:
    fail("cannot read the executable: " + str(error))
if digest != declared:
    fail("executable hash does not match binarySha256 in the artifact manifest")

print(json.dumps({
    "sourceCommit": source_commit,
    "profile": profile,
    "effectiveModules": effective,
    "binarySha256": digest,
    "target": target,
}, separators=(",", ":")))
PY
)
test -n "$identity"

# Only a valid artifact and a new destination reach this point. Resolve the
# disposable Docker socket now.
socket=$(realpath "$socket_arg")
test -S "$socket"

# Staging lives under the destination's parent so the final rename is atomic
# on one filesystem and the destination appears only when complete.
staging=$(mktemp -d "$output_parent/.nanofaas-package-image.XXXXXX")
run_token=$(basename -- "$staging")

mkdir -p "$fixture/rootfs/data" "$fixture/rootfs/etc/ssl/certs"
cp /etc/ssl/certs/ca-certificates.crt "$fixture/rootfs/etc/ssl/certs/"
LC_ALL=C ldd "$binary" > "$fixture/libraries"
awk '
    $2 == "=>" && $3 == "not" && $4 == "found" {
        print "error: required shared library " $1 " not found" > "/dev/stderr"
        missing = 1
    }
    $2 == "=>" && $3 ~ /^\// {print $3}
    $1 ~ /^\// {print $1}
    END {exit missing}
' "$fixture/libraries" > "$fixture/library-paths"
while IFS= read -r library; do
    mkdir -p "$fixture/rootfs$(dirname "$library")"
    cp -L "$library" "$fixture/rootfs$library"
done < "$fixture/library-paths"

tar -C "$fixture/rootfs" -cf "$fixture/rootfs.tar" .

# The unique label makes the imported image attributable to this run even when
# an identical rootfs already exists in the daemon. The archive stays untagged
# and is a plain `docker save` stream, not a registry image or OCI index.
image=$(runtime import \
    --change 'ENTRYPOINT ["/bin/nanofaas"]' \
    --change "LABEL nanofaas.package.run=$run_token" \
    "$fixture/rootfs.tar")
image_id=$(runtime image inspect --format '{{.Id}}' "$image")
image_label=$(runtime image inspect \
    --format '{{index .Config.Labels "nanofaas.package.run"}}' "$image_id")
if [ "$image_label" != "$run_token" ]; then
    printf 'error: imported image does not carry the run label\n' >&2
    exit 1
fi
image_size=$(runtime image inspect --format '{{.Size}}' "$image_id")

archive_name=nanofaas-control-plane-image.tar
archive="$staging/$archive_name"
runtime save -o "$archive" "$image_id"
archive_bytes=$(stat -c %s "$archive")
archive_sha256=$(sha256sum "$archive" | awk '{print $1}')

# Remove the temporary image before publishing. A successful package therefore
# leaves no image behind; the archive is the durable artifact.
runtime image rm "$image_id" >/dev/null
image=

python3 -I - "$staging/package-report.json" "$identity" \
    "$image_id" "$image_size" "$archive_bytes" "$archive_sha256" "$archive_name" <<'PY'
import json
import sys

report_path, identity_json, image_id, image_size, archive_bytes, archive_sha256, archive_name = sys.argv[1:8]
identity = json.loads(identity_json)
report = {
    "schemaVersion": 1,
    "packageType": "control-plane-image",
    "artifact": {
        "sourceCommit": identity["sourceCommit"],
        "profile": identity["profile"],
        "effectiveModules": identity["effectiveModules"],
        "binarySha256": identity["binarySha256"],
        "target": identity["target"],
    },
    "image": {
        "id": image_id,
        "sizeBytes": int(image_size),
        "entrypoint": ["/bin/nanofaas"],
    },
    "archive": {
        "file": archive_name,
        "format": "docker-save",
        "bytes": int(archive_bytes),
        "sha256": archive_sha256,
    },
}
with open(report_path, "w", encoding="utf-8") as handle:
    json.dump(report, handle, indent=2)
    handle.write("\n")
PY

# Publish the complete directory with a no-clobber rename. If the destination
# appeared while packaging ran, leave it untouched and fail.
if ! mv -T -n "$staging" "$output"; then
    printf 'error: cannot publish %s; destination may already exist\n' "$output" >&2
    exit 1
fi
if [ -e "$staging" ]; then
    printf 'error: destination %s already exists; refusing to overwrite\n' "$output" >&2
    exit 1
fi
staging=

printf 'image id: %s\n' "$image_id"
printf 'image bytes: %s\n' "$image_size"
printf 'archive: %s\n' "$output/$archive_name"
printf 'archive bytes: %s\n' "$archive_bytes"
printf 'archive sha256: %s\n' "$archive_sha256"
printf 'report: %s\n' "$output/package-report.json"
