#!/bin/bash
# Test-only wrapper for a host without delegated cgroups.
set -eu
runtime=${NANOFAAS_NATIVE_CRUN_BINARY:?set the path to the real crun executable}
args=()
kill_cmd=
for arg in "$@"; do
    if [ "$arg" = kill ]; then kill_cmd=1; fi
    if [ -n "$kill_cmd" ] && { [ "$arg" = --all ] || [ "$arg" = -a ]; }; then
        continue
    fi
    args+=("$arg")
done
exec "$runtime" --cgroup-manager=disabled "${args[@]}"
