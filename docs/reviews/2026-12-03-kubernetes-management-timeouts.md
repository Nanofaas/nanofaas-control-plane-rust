# Kubernetes management timeout boundary — root acceptance

Accepted as a private cfg(test) foundation after independent root run88567:
**955 core tests passed, 0 failed, 1 ignored**. Formatting and Clippy all-targets
passed, source hashes stayed identical across the run, normal dependency tree
and262 SDK files remained unchanged. [Receipt](../testing/m4-kubernetes-management-timeouts.json).

## Behavior and evidence

Management sends use Java's10s header deadline and15s action fail-safe. The
first is retryable transport failure; the action fail-safe covers the initial
send plus one401 refresh/replay and is terminal. Each management retry gets
its own action clock. Neither deadline covers response-body completion or the
whole retry loop. Existing bounded attempts, POST bytes, D24 wait and cancellation
remain intact. Watch requests bypass only these new deadlines and retain their
existing status/transport retry policy. Native from_config keeps its old policy.

Original Java proofs: [four request/body cases](../../tools/java-oracles/k8s-request-timeout/README.md),
[actual action fail-safe around401](../../tools/java-oracles/k8s-action-timeout/README.md),
and [no retry after bad response bodies](../../tools/java-oracles/k8s-response-body-boundary/README.md).
All use unchanged original source and local synthetic fixtures. No cluster.

## Review corrections

The first draft duplicated Result with another outcome enum and copied the
401 refresh/replay implementation. Both duplications were removed: one
execute_once path takes an optional header deadline, and the caller wraps that
same future in the optional action fail-safe. Native kube errors preserve their
original chain at the facade boundary. No new dependency, client buffer,
background timer or generic policy framework.

Root corrected the initial plan to retain watch retries. Root also required
three stronger controls: two individually timely sends whose combined401
sequence exceeds the action limit; cancellation observed beyond the original
header/backoff window; and a native request kept alive beyond both new default
deadlines, with its original connection still open. The latter uses a bounded
real-time startup wait followed by virtual time and a real I/O settling window.

The agent's first40-pass/2-failure run exposed fixture sequencing errors; those
were corrected. Its focused checks and Kubernetes regression preceded root's
full acceptance. Root did not infer completion from that report.

## Verification and limits

Commands: `cargo test -p nanofaas-control-plane --no-default-features --locked
--offline`; `cargo fmt --all -- --check`; `cargo clippy -p
nanofaas-control-plane --all-targets --locked --offline -- -D warnings`.
Tests include slow valid bodies, identical POST retries,11-attempt exhaustion,
401 replay, terminal action timeout, cancellation, watch streaming/retries and
native-constructor control. All application execution was local.

Explicit Config only: bootstrap, environment settings, connect/TLS mapping and
credential-source refresh remain separate work. Public provider/catalog/D23,
complete watch timing parity and optional-provider footprint remain open.
D25/D26 are pending decisions, not silently adopted here. The release checkpoint
on46c82bc excludes these test-only Kubernetes foundations.
