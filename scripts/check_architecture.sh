#!/bin/sh
# Same entry point for local use and a CI job; no .local configuration required.
set -eu
# Also covers cargo metadata spawned internally by archunit.
export CARGO_NET_OFFLINE=true
cd "$(dirname "$0")/.."
output=${1:-target/architecture}
mkdir -p "$output"
python3 -m unittest discover -s scripts -p test_components.py
python3 scripts/check_architecture_dependencies.py --self-test
python3 scripts/check_architecture_dependencies.py --output "$output/dependencies.json"
cargo test --manifest-path tools/architecture/Cargo.toml --locked --offline
python3 scripts/check_module_sources.py > "$output/source.json"
