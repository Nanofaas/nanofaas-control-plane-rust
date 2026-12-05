#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    printf '%s\n' "Usage: $0 /absolute/path/to/containerd" >&2
    exit 2
fi
daemon=$(realpath "$1")
test_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
test -n "${NANOFAAS_NATIVE_CRUN-}"
test -n "${NANOFAAS_NATIVE_CNI-}"

exec systemd-run --user --scope --quiet -p Delegate=yes \
    unshare --user --map-root-user --cgroup --mount --propagation private \
    sh -eu -s -- "$daemon" "$test_dir" <<'ISOLATED'
daemon=$1
test_dir=$2
view=$(mktemp -d /tmp/nanofaas-cgroup-view.XXXXXX)
cleanup() {
    if [ -n "${bound-}" ]; then
        umount /sys/fs/cgroup
    fi
    if [ -n "${mounted-}" ]; then
        umount "$view"
    fi
    rmdir "$view"
}
trap cleanup EXIT
mount -t cgroup2 none "$view"
mounted=1
mount --bind "$view" /sys/fs/cgroup
bound=1
# Keep the delegated root process-free so cgroup v2 can enable controllers.
mkdir /sys/fs/cgroup/runner
printf '%s\n' "$$" > /sys/fs/cgroup/runner/cgroup.procs
printf '%s\n' '+cpu +memory +pids' > /sys/fs/cgroup/cgroup.subtree_control
export NANOFAAS_NATIVE_CGROUP=/nanofaas-task
if [ "${NANOFAAS_NATIVE_CONTROL_PLANE-}" != 1 ]; then
    export NANOFAAS_NATIVE_CNI_INGRESS=1
    export NANOFAAS_NATIVE_RESTART=1
fi
sh "$test_dir/native-overlayfs.sh" "$daemon"
ISOLATED
