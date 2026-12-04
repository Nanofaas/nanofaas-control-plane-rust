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

## Follow-up: native refresh and certificate boundaries

The expanded probe also verifies two limits of that approach on the same pinned
dependencies, with synthetic local commands and invocation counters:

- An exec token with expirationTimestamp `2000-01-01T00:00:00Z` executes twice:
  once during auth-layer construction and once while capturing the header. The
  captured header is sensitive. Thus the no-expiry one-execution result cannot
  be generalized to all exec credentials.
- Certificate/key output makes `auth_layer()` return None after one execution.
  Calling public `rustls_client_config()` executes the command a second time.
  The deliberately invalid synthetic identity then fails TLS parsing. This
  demonstrates the second execution and missing header, not successful mTLS or
  extraction of certificate bytes through a public API.

The probe builds no native Client and sends no HTTP request. Its temporary TLS
configuration uses an empty root list to avoid OS trust lookup; it is never used
for a connection. It installs the already-available AWS-LC provider only in this
standalone probe process. No product configuration or dependency changes.

Root replay passed all assertions. These are native-Rust observations, not Java
parity evidence or Java bug reports. Original Fabric8 KubeConfigUtils selects
token before certificate and does not consult exec expiration in its merge path;
its runtime exec behavior still needs a dedicated original-Java oracle before
the plugin implementation is accepted. Native auth-layer reuse alone is therefore
not yet an accepted general exec implementation.
