# Review of the private containerd configuration

The frozen DeepSeek configuration compiled with `containerd-backend`.
The core build failed with `E0425` because the provider structures and
constants were feature-gated while both `impl` blocks were visible.
The review applies the same Linux feature gate to the implementations.

The resolver consults `XDG_RUNTIME_DIR` for a missing or blank socket and
consults `HOME` only if a rootless directory needs its default. Explicit
paths work without either environment variable. Path and timeout validation
runs once after resolution. It rejects relative paths, paths that cannot be
written to the UTF-8 recovery record, embedded NUL and zero timeouts.

```sh
cargo check --locked --offline -p nanofaas-control-plane \
  --no-default-features --bin nanofaas-control-plane
cargo test --locked --offline -p nanofaas-control-plane \
  --no-default-features --features containerd-backend --lib containerd_config_tests
```

This review covers resolution of the typed configuration. Startup input
selection, construction of the provider facade, and the full process test
with the native daemon are pending.
