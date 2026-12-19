# Kubernetes private provider — root acceptance

Accepted after independent root run13180: **977 core tests passed, zero failed,
one ignored**. Formatting, Clippy, stable source hashes, normal core dependency
tree and262 SDK files passed. No dependencies added. [Receipt](../testing/m4-kubernetes-private-provider.json).

## Composition and ownership

One concrete provider connects the existing resource manager, native watcher
and ordinary pool. Observation starts lazily before resource writes. The
service-to-pool index retains only per-Pod concurrency and reachable counts;
the read-only view shares the existing compact slice store. Weak callbacks
avoid ownership cycles. Lifecycle mutations require the caller's existing
catalog serialization; acquire and observer updates perform no network I/O
under their short locks. No second catalog or lifecycle authority is introduced.

Follow adopts slices already listed. Failed environment updates retain new
pool limits; failed deprovision retains the cleanup handle and pool, while
successful cleanup closes it. Status takes the minimum of desired, Deployment
ready and reachable backend count. Shutdown/Drop close pools and observation;
external leases cannot dispatch after close and can still release safely.

D25, approved2026-12-04, returns the previous service label from the same map
insertion and notifies old then new after publishing the replacement. Unchanged
service receives one notification. The two-pool HTTP/watch regression proves
that a moved Pod stops serving A, appears in B, another A slice survives and
an outstanding A lease cannot dispatch the moved Pod.

D27, approved2026-12-04, bounds endpoint count, computes in u64 and caps the
global pool limit at i32::MAX. Per-Pod limits remain unchanged. Actual admission
now succeeds for the second lease in both original overflowing examples;
zero/ordinary/exact-cap/usize::MAX arithmetic controls pass. Original Java bug
oracles remain unchanged ([#300](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/300),
[#301](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/301)).

## Review and verification

Root initial check passed972 tests before strengthening/corrections. Root
required held-lease dispatch fencing after close, a gated late event with
proof of processing by the same observer, and a management-client integration
case showing an identical POST retried after503 alongside a live watch.
Most fault-path provider cases intentionally disable management retries; the
additional integration case uses for_management. Both scopes are explicit.
Root also gated three observer regressions so initial-list notification cannot
race the test's event-log reset. The fixture's former timed-event variant was
replaced, not left as unused parallel machinery.

DeepSeek demonstrated behavioral RED for old-service invalidation, actual
old-pool dispatch and both arithmetic/admission overflow expectations before
fixing them. Agent focused GREEN:19 provider,41 observer,185 Kubernetes tests.
Root then ran the full core suite, fmt, clippy, source hash comparison, normal
dependency comparison and SDK hash check on the frozen final source.

Reproduce using the installed toolchain: `cargo test -p nanofaas-control-plane
--no-default-features --locked --offline`, `cargo fmt --all -- --check`,
`cargo clippy -p nanofaas-control-plane --all-targets --locked --offline -- -D warnings`.

## Limits

This remains cfg(test) with synthetic loopback HTTP and native watcher, not a
real cluster or publicly enabled module. Bootstrap D26, credential-source
refresh, public catalog/API/D23 removal-pending409, generation-fenced physical
dispatch and full watcher timing parity remain gates. The ordinary pool needs
no timeout state because this path does not run runtime probes; invocation
transport deadlines remain a subsequent integration concern. The prior core
release measurements exclude Kubernetes and are not a provider footprint.
