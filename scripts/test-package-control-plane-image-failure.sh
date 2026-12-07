#!/bin/sh
# Focused failure-path check for scripts/package-control-plane-image.sh.
#
# Invalid artifact metadata and an existing destination fail before resolution
# of the Docker socket. Unresolved shared libraries fail before any Docker
# command. No Docker daemon is used.
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
packager="$script_dir/package-control-plane-image.sh"
work=$(mktemp -d "${TMPDIR:-/tmp}/nanofaas-package-failure.XXXXXX")
trap 'rm -rf "$work"' EXIT

make_binary() {
    artifact=$1
    mkdir -p "$artifact"
    printf '#!/bin/sh\nexit 0\n' > "$artifact/nanofaas-control-plane"
    chmod +x "$artifact/nanofaas-control-plane"
}

write_manifest() {
    artifact=$1
    digest=$2
    python3 -I - "$artifact" "$digest" <<'PY'
import json
import pathlib
import sys

artifact = pathlib.Path(sys.argv[1])
manifest = {
    "schemaVersion": 1,
    "requestedModules": [],
    "effectiveModules": [],
    "dependencyFeatures": [],
    "sourceCommit": "0" * 40,
    "lockfileSha256": "0" * 64,
    "target": "x86_64-unknown-linux-gnu",
    "rustcVersion": "test",
    "profile": "release",
    "tls": "none",
    "binarySha256": sys.argv[2],
}
(artifact / "artifact-manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
PY
}

# Case 1: the executable hash does not match the manifest. The socket path is
# deliberately nonexistent; artifact validation must fail before socket
# resolution and before Docker.
bad="$work/bad"
make_binary "$bad"
write_manifest "$bad" "$(printf '%064d' 0)"
if sh "$packager" "$work/missing.sock" "$bad" "$work/bad-output" 2>"$work/bad.err"; then
    printf 'expected packaging to reject a mismatched artifact\n' >&2
    exit 1
fi
test ! -e "$work/bad-output"
grep -q 'executable hash does not match' "$work/bad.err"

# Case 2: a valid artifact with an existing destination. The destination must
# remain untouched and no archive or report may be created.
good="$work/good"
make_binary "$good"
digest=$(sha256sum "$good/nanofaas-control-plane" | awk '{print $1}')
write_manifest "$good" "$digest"
mkdir -p "$work/existing"
printf 'sentinel\n' > "$work/existing/sentinel"
if sh "$packager" "$work/missing.sock" "$good" "$work/existing" 2>"$work/existing.err"; then
    printf 'expected packaging to refuse an existing destination\n' >&2
    exit 1
fi
test "$(cat "$work/existing/sentinel")" = 'sentinel'
test ! -e "$work/existing/nanofaas-control-plane-image.tar"
test ! -e "$work/existing/package-report.json"
grep -q 'already exists' "$work/existing.err"

# GNU ldd can return success while reporting an unresolved required library.
# Give the script a socket pathname and trap any attempt to invoke Docker.
python3 -I - "$work" <<'PY_SOCKET'
import os
import socket
import sys

os.chdir(sys.argv[1])
with socket.socket(socket.AF_UNIX) as server:
    server.bind("local.sock")
PY_SOCKET
mkdir "$work/bin"
cat > "$work/bin/ldd" <<'MOCK_LDD'
#!/bin/sh
printf '%s\n' 'libnanofaas-missing.so => not found'
MOCK_LDD
cat > "$work/bin/docker" <<'MOCK_DOCKER'
#!/bin/sh
printf '%s\n' "$*" > "$NANOFAAS_TEST_DOCKER_CALL"
exit 1
MOCK_DOCKER
chmod +x "$work/bin/ldd" "$work/bin/docker"
if PATH="$work/bin:$PATH" NANOFAAS_TEST_DOCKER_CALL="$work/docker-called" \
    sh "$packager" "$work/local.sock" "$good" "$work/library-output" 2>"$work/library.err"; then
    printf 'expected packaging to reject an unresolved shared library\n' >&2
    exit 1
fi
test ! -e "$work/library-output"
if [ -e "$work/docker-called" ]; then
    printf 'packaging contacted Docker despite an unresolved shared library\n' >&2
    exit 1
fi
grep -q 'required shared library libnanofaas-missing.so not found' "$work/library.err"

printf '%s\n' 'bad-artifact=rejected existing-destination=untouched unresolved-library=rejected docker=not-invoked'
