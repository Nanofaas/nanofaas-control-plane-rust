#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    printf '%s\n' "Usage: $0 /absolute/path/to/containerd" >&2
    exit 2
fi
daemon=$(realpath "$1")
test_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
set -- --user --map-root-user --mount --propagation private --net --pid --mount-proc --kill-child
if [ "${NANOFAAS_NATIVE_SUBUIDS-}" = 1 ]; then
    set -- "$@" --map-auto
fi
exec unshare "$@" \
    sh -eu -s -- "$daemon" "$test_dir" <<'ISOLATED'
daemon=$1
test_dir=$2
workspace=$(dirname "$test_dir")
test_target=native_overlayfs
if [ -n "${NANOFAAS_NATIVE_CRUN-}" ]; then
    test -x "$NANOFAAS_NATIVE_CRUN"
    test -x "$NANOFAAS_NATIVE_BUSYBOX"
    command -v containerd-shim-runc-v2 >/dev/null
    test_target=native_task
fi
case ${NANOFAAS_NATIVE_STOP-} in
    '') ;;
    term|kill) test "$test_target" = native_task ;;
    *) printf '%s\n' 'NANOFAAS_NATIVE_STOP must be term or kill' >&2; exit 2 ;;
esac
if [ "${NANOFAAS_NATIVE_CNI_INGRESS-}" = 1 ]; then
    test -n "${NANOFAAS_NATIVE_CNI-}"
    test -z "${NANOFAAS_NATIVE_STOP-}"
fi
if [ -n "${NANOFAAS_NATIVE_CNI-}" ]; then
    test "$test_target" = native_task
fi
if [ "${NANOFAAS_NATIVE_RESTART-}" = 1 ]; then
    test "${NANOFAAS_NATIVE_CNI_INGRESS-}" = 1 || test "${NANOFAAS_NATIVE_CONTROL_PLANE-}" = 1
    test -n "${NANOFAAS_NATIVE_CGROUP-}"
fi
if [ "${NANOFAAS_NATIVE_CONTROL_PLANE-}" = 1 ]; then
    test -n "${NANOFAAS_NATIVE_CNI-}"
    test -z "${NANOFAAS_NATIVE_CNI_INGRESS-}${NANOFAAS_NATIVE_STOP-}"
fi
if [ -n "${NANOFAAS_NATIVE_CONTROL_PLANE_BINARY-}" ]; then
    test -x "$NANOFAAS_NATIVE_CONTROL_PLANE_BINARY"
    test "${NANOFAAS_NATIVE_CONTROL_PLANE-}" = 1
    test -n "${NANOFAAS_NATIVE_ONE_SHOT_ROOTFS-}"
    test -n "${NANOFAAS_NATIVE_CGROUP-}"
    test "${NANOFAAS_NATIVE_RESTART-}" != 1
fi
fixture=$(mktemp -d /tmp/nanofaas-native-overlayfs.XXXXXX)
registry_pid=
daemon_pid=
tester_pid=
cni_attempted=
cleanup() {
    status=$?
    if [ -n "$tester_pid" ]; then
        kill "$tester_pid" 2>/dev/null || true
        wait "$tester_pid" 2>/dev/null || true
    fi
    if [ -n "$registry_pid" ]; then
        kill "$registry_pid" 2>/dev/null || true
        wait "$registry_pid" 2>/dev/null || true
    fi
    if [ -n "$daemon_pid" ]; then
        kill "$daemon_pid" 2>/dev/null || true
        wait "$daemon_pid" 2>/dev/null || true
    fi
    if [ -n "$cni_attempted" ]; then
        python3 "$test_dir/fixture_cni.py" del "$fixture" || status=1
        ip netns delete nanofaas-cni-check || status=1
    fi
    if [ -d "$fixture/cni-state" ]; then
        for path in "$fixture"/cni-state/*.netns "$fixture"/cni-state/*.rootfs; do
            if [ -e "$path" ] && mountpoint -q "$path"; then
                umount "$path" || status=1
            fi
        done
    fi
    if [ -f "$fixture/run-mounted" ]; then
        if mountpoint -q /run/netns; then
            umount /run/netns || status=1
        fi
        if [ "$status" -eq 0 ]; then
            umount /run || status=1
        else
            umount --lazy /run
        fi
    fi
    if [ "$status" -eq 0 ]; then
        umount "$fixture" || status=1
    else
        umount --lazy "$fixture"
    fi
    rmdir "$fixture"
    exit "$status"
}
trap cleanup EXIT
size=32m
if [ -n "${NANOFAAS_NATIVE_ONE_SHOT_ROOTFS-}" ]; then
    test -x "$NANOFAAS_NATIVE_ONE_SHOT_ROOTFS/bin/fixture"
    test "${NANOFAAS_NATIVE_CNI_INGRESS-}" = 1 || test "${NANOFAAS_NATIVE_CONTROL_PLANE-}" = 1
    size=64m
fi
mount -t tmpfs -o "size=$size" tmpfs "$fixture"
# containerd also creates its default shim directory even with a custom state dir.
mkdir "$fixture/run"
mount --bind "$fixture/run" /run
touch "$fixture/run-mounted"
ip link set lo up
if [ -n "${NANOFAAS_NATIVE_CNI-}" ]; then
    if [ "${NANOFAAS_NATIVE_CONTROL_PLANE-}" = 1 ]; then
        # The Rust lifecycle owns the attachment. Supply only the operator
        # configuration and a private state directory; the control-plane test
        # creates the namespace and runs ADD itself.
        mkdir -p "$fixture/cni-config" "$fixture/cni-state"
        python3 "$test_dir/fixture_cni.py" configure "$fixture"
        export NANOFAAS_NATIVE_CNI_CONFIG="$fixture/cni-config"
        export NANOFAAS_NATIVE_CNI_STATE="$fixture/cni-state"
    else
        ip netns add nanofaas-cni-check
        export NANOFAAS_NATIVE_NETNS=/run/netns/nanofaas-cni-check
        cni_attempted=1
        python3 "$test_dir/fixture_cni.py" add "$fixture"
        export NANOFAAS_NATIVE_CNI_RESULT="$fixture/cni-result.json"
    fi
fi
mkdir -p "$fixture/registry-hosts/registry.invalid"
cat > "$fixture/registry-hosts/registry.invalid/hosts.toml" <<'TOML'
server = "http://127.0.0.1:5284"
TOML
cat > "$fixture/config.toml" <<TOML
version = 3
root = "$fixture/root"
state = "$fixture/state"
disabled_plugins = ["io.containerd.cri.v1.images", "io.containerd.cri.v1.runtime", "io.containerd.grpc.v1.cri"]
[grpc]
address = "$fixture/containerd.sock"
TOML
python3 "$test_dir/fixture_registry.py" "$fixture" >"$fixture/registry.log" 2>&1 &
registry_pid=$!
start_daemon() {
    "$daemon" --config "$fixture/config.toml" >>"$fixture/daemon.log" 2>&1 &
    daemon_pid=$!
    for attempt in $(seq 1 50); do
        if [ -S "$fixture/containerd.sock" ] && [ -f "$fixture/registry-ready" ]; then
            return 0
        fi
        kill -0 "$daemon_pid" 2>/dev/null && kill -0 "$registry_pid" 2>/dev/null || break
        sleep 0.1
    done
    return 1
}
run_test() {
    if [ -n "${NANOFAAS_NATIVE_CONTROL_PLANE_BINARY-}" ]; then
        python3 "$test_dir/fixture_control_plane_process.py"
        return
    fi
    if [ "${NANOFAAS_NATIVE_CONTROL_PLANE-}" = 1 ]; then
        cargo test --locked --offline --manifest-path "$workspace/../../../Cargo.toml" \
            -p nanofaas-control-plane --no-default-features --features containerd-backend \
            --lib product_launch_on_native_daemon -- --ignored
        return
    fi
    manifest="$workspace/Cargo.toml"
    if [ "$test_target" = native_task ]; then
        manifest="$workspace/../../../tools/containerd-probe/Cargo.toml"
    fi
    cargo test --locked --offline --manifest-path "$manifest" \
        --test "$test_target" -- --ignored
}
run_with_restart() {
    run_test &
    tester_pid=$!
    while [ ! -f "$fixture/restart-request" ] && kill -0 "$tester_pid" 2>/dev/null; do
        sleep 0.1
    done
    if [ -f "$fixture/restart-request" ]; then
        kill "$daemon_pid" && wait "$daemon_pid" || return 1
        rm -f "$fixture/containerd.sock" "$fixture/containerd.sock.ttrpc" || return 1
        start_daemon && touch "$fixture/daemon-restarted" || return 1
    fi
    result=0
    wait "$tester_pid" || result=$?
    tester_pid=
    if [ "$result" -eq 0 ] && [ ! -f "$fixture/daemon-restarted" ]; then
        printf '%s\n' 'native restart was requested but the daemon was never restarted' >&2
        return 1
    fi
    return "$result"
}
export NANOFAAS_NATIVE_CONTAINERD_DIR="$fixture"
action=run_test
if [ "${NANOFAAS_NATIVE_RESTART-}" = 1 ]; then
    action=run_with_restart
fi
if ! start_daemon || ! "$action"; then
    cat "$fixture/daemon.log" "$fixture/registry.log" >&2
    exit 1
fi
ISOLATED
