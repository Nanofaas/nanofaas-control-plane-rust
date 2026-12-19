# Bundled Holt guest

These assets are byte-for-byte copies of the original NanoFaaS guest and test
vectors at commit `8a681ff4a83badd28f8350f68f227737e8cb5ce8`. The binaries
are compiled from Rust in the Java repository. The Rust host embeds the pinned
guest, so builds do not need a WASM compiler or a Gradle step.

Set `JAVA_REPO` to the path of a Java repository checkout containing that commit.

```sh
git -C "${JAVA_REPO:?}" show 8a681ff4a83badd28f8350f68f227737e8cb5ce8:platform/modules/forecasting-wasm/src/main/resources/wasm/holt-v1.wasm \
  | cmp - platform/modules/forecasting-wasm/assets/holt-v1.wasm
cargo test --locked --manifest-path platform/modules/forecasting-wasm/Cargo.toml --features server
cargo test --locked --no-default-features --features forecasting,forecasting-wasm,runtime-config \
  -p nanofaas-control-plane --lib forecast
```

The test checks the guest hash, pinned Java vectors and execution at the
maximum supported history and horizon. Wasmi validates the binary and uses
one store per enabled control plane. The empty linker exposes no host APIs.
The store limits linear memory to 16 MiB and resets the fuel budget for each
query. Wasmi's automatic dispatch uses a loop on builds without reliable
tail calls. The maximum-dimension regression caught a native stack overflow
when automatic dispatch was disabled in an unoptimized build.
