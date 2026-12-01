# Unchanged Rust SDK: local integration

The existing Rust SDK at Java reference
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205` was used as a path dependency of a
separate test function. It is not a dependency of the control-plane workspace.
The 262 tracked SDK files still match their pre-port SHA-256 baseline.

The local chain client → Rust control plane → Rust SDK runtime → handler passed
three cases: handler-selected HTTP 200, 404 and 500. All three are successful
invocation envelopes, with the selected HTTP status preserved. Checks also cover
execution identity, trace identity, metadata, transport headers overriding forged
body headers, lowercase response header keys with the original ETag value, and
immediate terminal execution status. Both processes bind only loopback interfaces.

Reproduce from the Rust repository, with the local toolchain activated:

```bash
export SDK_ROOT="$(realpath ../nanofaas/sdks/rust)"
python3 - <<'PY'
import json, os, shutil
from pathlib import Path
probe = Path('.local/sdk-probe')
(probe / 'src').mkdir(parents=True, exist_ok=True)
shutil.copyfile('tests/fixtures/sdk_function.rs', probe / 'src/main.rs')
(probe / 'Cargo.toml').write_text('''[package]
name = "nanofaas-sdk-compatibility-probe"
version = "0.0.0"
edition = "2024"
publish = false
[workspace]
[dependencies]
nanofaas-sdk = { path = SDK_PATH }
serde_json = "1"
tokio = { version = "1", features = ["rt", "macros", "net", "signal"] }
'''.replace('SDK_PATH', json.dumps(str(Path(os.environ['SDK_ROOT']).resolve()))))
PY
cargo build --manifest-path .local/sdk-probe/Cargo.toml --target-dir target/sdk-probe
cargo build -p nanofaas-control-plane --locked
python3 scripts/check_sdk_rust_local.py \
  --server-binary target/debug/nanofaas-control-plane \
  --function-binary target/sdk-probe/debug/nanofaas-sdk-compatibility-probe
```

The probe's own Cargo.lock is created under `.local/sdk-probe`; retain it and add
`--locked` for subsequent builds of that probe. Its dependencies and output stay
outside the production workspace and SDK source tree.

This is M1 EXTERNAL dispatch compatibility, with callbacks unset and retry zero;
it does not establish full SDK lifecycle/callback compatibility. Python SDK
execution was not tested: this host has Python 3.11.2, whereas that SDK requires
Python ≥3.12 and its runtime dependencies are not installed. Other SDK language
runtimes remain separate acceptance checks.
