#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    printf '%s\n' "Usage: $0 /absolute/path/to/cni-plugins" >&2
    exit 2
fi
plugin_dir=$(realpath "$1")
for plugin in bridge host-local firewall loopback; do
    test -x "$plugin_dir/$plugin"
done
test_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo=$(CDPATH= cd -- "$test_dir/../../../.." && pwd)
exec unshare --user --map-root-user --mount --propagation private --net \
    sh -eu -s -- "$repo" "$plugin_dir" <<'ISOLATED'
repo=$1
export NANOFAAS_NATIVE_CNI=$2
state=$(mktemp -d /tmp/nanofaas-native-cni.XXXXXX)
cleanup() {
    status=$?
    for path in "$state"/namespaces/*.netns; do
        if mountpoint -q "$path"; then
            umount "$path" || exit 1
        fi
    done
    rm -rf "$state"
    exit "$status"
}
trap cleanup EXIT
ip link set lo up
# iptables runs in the private network namespace and needs its own writable lock.
export XTABLES_LOCKFILE="$state/xtables.lock"
export NANOFAAS_NATIVE_CNI_STATE="$state/namespaces"
cd "$repo"
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
    --features containerd-backend --lib native_cni_chain -- --ignored --nocapture
ISOLATED
