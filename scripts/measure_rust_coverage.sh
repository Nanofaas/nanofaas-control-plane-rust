#!/bin/sh
# Linux coverage across the core and the public module recipes.
set -eu
cd "$(dirname "$0")/.."
root=$PWD
if ! command -v "${PROTOC:-protoc}" >/dev/null 2>&1; then
    echo "protoc is required for the containerd coverage profile. Set PROTOC to its path." >&2
    exit 1
fi
export CARGO_NET_OFFLINE=true
output=${1:-target/coverage}
mkdir -p "$output"
output=$(cd "$output" && pwd -P)
tool_target=${CARGO_TARGET_DIR:-"$root/target"}
export CARGO_TARGET_DIR="$output/cargo"
# Clear only coverage data for this command's dedicated Cargo target.
cargo llvm-cov clean --workspace

cargo llvm-cov --no-report --workspace --locked --offline -- --test-threads=4

measure() {
    features=$1
    shift
    cargo llvm-cov --no-report --locked --offline -p nanofaas-control-plane \
        --no-default-features --features "$features" --lib "$@" -- --test-threads=4
}

measure async-queue,autoscaler,build-metadata,concurrency-control,k8s-deployment-provider,offload,runtime-config,sync-queue \
    --test catalog_restart --test m3_async_queue --test m3_sync_queue --test runtime_config \
    --test m3_concurrency_control --test m3_function_timers \
    --test m3_application_counters --test m3_queue_metrics
measure build-metadata,container-deployment-provider,forecasting,offload,p2p-discovery,sync-queue \
    --test offload_runtime_process
measure forecasting,forecasting-wasm,runtime-config --test forecasting_profile
measure containerd-deployment-provider
measure autoscaler,k8s-deployment-provider,sync-queue --test catalog_restart
measure p2p-discovery --test p2p_membership_process

native_coverage() (
    name=$1
    target="$CARGO_TARGET_DIR/llvm-cov-target"
    cargo llvm-cov show-env --sh > "$output/$name.env"
    . "$output/$name.env"
    export CARGO_TARGET_DIR="$target" LLVM_PROFILE_FILE="$target/$name-%p-%m.profraw"
    sh "$root/tools/containerd-transport-probe/tests/native-delegated.sh" \
        "$NANOFAAS_COVERAGE_NATIVE_CONTAINERD"
)

if [ -n "${NANOFAAS_COVERAGE_NATIVE_CONTAINERD:-}" ]; then
    (
        export NANOFAAS_NATIVE_CONTROL_PLANE=1 NANOFAAS_NATIVE_RESTART=1
        native_coverage workspace-native
    )
fi

cargo llvm-cov report --workspace --locked --offline --include-build-script \
    --json --output-path "$output/workspace.json"
cargo llvm-cov report --workspace --locked --offline --include-build-script \
    --lcov --output-path "$output/workspace.lcov"

(
    cd tools/containerd-transport-probe
    export CARGO_TARGET_DIR="$output/containerd-cargo"
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --locked --offline -- --test-threads=4
    if [ -n "${NANOFAAS_COVERAGE_NATIVE_CONTAINERD:-}" ]; then
        unset NANOFAAS_NATIVE_CONTROL_PLANE
        native_coverage transport-native
    fi
    cargo llvm-cov report --locked --offline \
        --json --output-path "$output/containerd-transport.json"
    cargo llvm-cov report --locked --offline \
        --lcov --output-path "$output/containerd-transport.lcov"
)

CARGO_TARGET_DIR="$tool_target" cargo run --quiet --locked --offline \
    --manifest-path tools/architecture/Cargo.toml --bin coverage-scope -- \
    "$output/workspace.lcov" "$output/containerd-transport.lcov" > "$output/product-lines.json"
