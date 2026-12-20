# Forecasting WASM release

The Linux x86-64 build from `ac5f4207518837dc1c85700e8307ec19cf6e135c`
selects exactly `forecasting`, `forecasting-wasm` and `runtime-config`.
The verified executable is 9,572,216 bytes. Its SHA-256 is
`d068525aa49f06541f7c94033be5010b6e9b9f24a56859e1b503fa8483195221`.

Three local processes started with `holt_wasm`, switched to `ewma`
and switched back via the live configuration endpoint. Each process
reached configuration revision 2, returned HTTP 200 on the forecast
trace endpoint and shut down with exit code 0. Kernel peak RSS was
7,720,960, 7,487,488 and 7,593,984 bytes. The median was 7,593,984 bytes.
This measures startup and two configuration changes on loopback.
Forecast evaluation was verified separately through the pinned Java
vectors and the maximum supported guest input.

Run these commands from a clean checkout with the Rust toolchain installed.

```sh
export CARGO_NET_OFFLINE=true
out=$(mktemp -d)
cargo run --locked --offline -p xtask -- build --verify --profile release \
  --modules forecasting,forecasting-wasm,runtime-config --output "$out"
python3 scripts/test-forecasting-wasm-release.py "$out"
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features forecasting,forecasting-wasm,runtime-config --lib forecasting_wasm::tests
```
