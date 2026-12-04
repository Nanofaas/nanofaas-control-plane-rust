# Native auth-layer feasibility probe

With the repository's Rust toolchain/dependencies installed:

```sh
python3 tools/kubernetes-native-auth-probe/run.py
```

The runner creates a uniquely named disposable Cargo example, executes it using
the locked dev dependencies, then removes only its own source. No `.local`
files, new dependencies or persistent Cargo targets are required.

Root verified on kube 5.2.0/Rust 1.100.1: `ConfigExt::auth_layer()` can wrap a
local capture service through type inference even though its concrete return
type is in a private module. The service must return an HTTP Response and use
a boxed error to satisfy both native layer branches. The probe checks a
sensitive inline bearer header and a sensitive token from a synthetic local
exec command, which runs exactly once and has no expiry field.

No native Client is constructed; no HTTP request, real credential discovery,
cluster or remote test is involved. The shell command emits fixed synthetic
JSON and updates only its temporary invocation counter.

This is a candidate way to reuse native token extraction without rebuilding
TLS/transport. It does NOT prove Java precedence, exec expiry/refresh, OIDC,
certificate-returning exec, cancellation, header encoding or plugin parity.
These gates remain open before using it in the source-backed client. The
probe does not change the current unsupported plugin outcome.
