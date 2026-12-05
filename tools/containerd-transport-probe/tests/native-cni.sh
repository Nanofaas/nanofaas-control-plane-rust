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
repo=$(CDPATH= cd -- "$test_dir/../../.." && pwd)
exec unshare --user --map-root-user --mount --propagation private --net \
    sh -eu -s -- "$repo" "$plugin_dir" <<'ISOLATED'
repo=$1
export NANOFAAS_NATIVE_CNI=$2
state=$(mktemp -d /tmp/nanofaas-native-cni.XXXXXX)
netns=nanofaas-cni-check
isolated_run=
cleanup() {
    status=$?
    if [ -n "$isolated_run" ]; then
        if [ -e "/run/netns/$netns" ]; then
            ip netns delete "$netns" || status=1
        fi
        if mountpoint -q /run/netns; then
            umount /run/netns || status=1
        fi
        umount /run || status=1
    fi
    if mountpoint -q "$state"; then umount "$state" || status=1; fi
    rmdir "$state"
    exit "$status"
}
trap cleanup EXIT
mount -t tmpfs -o size=1m tmpfs "$state"
mount --bind "$state" /run
isolated_run=1
ip link set lo up
ip netns add "$netns"
export NANOFAAS_NATIVE_NETNS="/run/netns/$netns"
cd "$repo"
cargo test --locked --offline -p nanofaas-control-plane --lib native_cni_chain -- --ignored --nocapture
ISOLATED
