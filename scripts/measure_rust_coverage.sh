#!/bin/sh
# Linux coverage across the core and the public module recipes.
set -eu
cd "$(dirname "$0")/.."
if ! command -v "${PROTOC:-protoc}" >/dev/null 2>&1; then
    echo "protoc is required for the containerd coverage profile. Set PROTOC to its path." >&2
    exit 1
fi
export CARGO_NET_OFFLINE=true
output=${1:-target/coverage}
mkdir -p "$output"
output=$(cd "$output" && pwd -P)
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
    --test catalog_restart --test m3_async_queue --test m3_sync_queue --test runtime_config
measure build-metadata,container-deployment-provider,forecasting,offload,p2p-discovery,sync-queue \
    --test offload_runtime_process
measure forecasting,forecasting-wasm,runtime-config --test forecasting_profile
measure containerd-deployment-provider
measure autoscaler,k8s-deployment-provider,sync-queue --test catalog_restart
measure p2p-discovery --test p2p_membership_process

if [ -n "${NANOFAAS_COVERAGE_NATIVE_CONTAINERD:-}" ]; then
    (
        cargo llvm-cov show-env --sh > "$output/native-coverage.env"
        . "$output/native-coverage.env"
        export CARGO_TARGET_DIR="$output/cargo/llvm-cov-target"
        export LLVM_PROFILE_FILE="$CARGO_TARGET_DIR/containerd-native-%p-%m.profraw"
        export NANOFAAS_NATIVE_CONTROL_PLANE=1 NANOFAAS_NATIVE_RESTART=1
        sh tools/containerd-transport-probe/tests/native-delegated.sh \
            "$NANOFAAS_COVERAGE_NATIVE_CONTAINERD"
    )
fi

cargo llvm-cov report --workspace --locked --offline --include-build-script \
    --json --output-path "$output/workspace.json"

CARGO_TARGET_DIR="$output/containerd-cargo" cargo llvm-cov \
    --manifest-path tools/containerd-transport-probe/Cargo.toml --locked --offline \
    --json --output-path "$output/containerd-transport.json" -- --test-threads=4
