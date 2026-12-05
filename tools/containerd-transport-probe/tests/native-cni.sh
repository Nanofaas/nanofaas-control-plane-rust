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
netns="$state/netns"
cleanup() {
    status=$?
    if mountpoint -q "$netns"; then
        umount "$netns" || exit 1
    fi
    rm -f "$netns"
    rmdir "$state"
    exit "$status"
}
trap cleanup EXIT
ip link set lo up
touch "$netns"
unshare --net="$netns" -- true
export NANOFAAS_NATIVE_NETNS="$netns"
cd "$repo"
cargo test --locked --offline -p nanofaas-control-plane --lib native_cni_chain -- --ignored --nocapture
ISOLATED
