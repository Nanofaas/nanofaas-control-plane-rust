# D27 — Kubernetes global pool limit arithmetic

Status: proposed, not approved. Java issue [#301](https://github.com/Nanofaas/nanofaas/issues/301).

The source-pinned [four-case Java proof](../../tools/java-oracles/k8s-pool-limit-overflow/README.md)
executes the original pool after evaluating the provider expression. With two
endpoints, increasing per-Pod concurrency from 1073741823 to 1073741824
collapses the global cap from 2147483646 to 1. This is signed int overflow.
The full provider/API runtime is not executed; no production impact frequency
is claimed.

Propose computing the product in u64, capped to i32::MAX before conversion to
the existing usize pool limit. This retains Java's representable positive cap
and avoids architecture-dependent limits or a panic, with no additional state,
allocation, dependencies, SDK or input-validation changes. Inputs before the
signed overflow boundary are identical. The cap remains independent of the
outer function's concurrency gate; this proposal does not add a new limiter.

Until approval the private provider task preserves explicit Java wrapping
arithmetic. Verification after approval: two endpoints at the boundary admit
the second lease, normal and exact-cap cases unchanged, per-Pod limits remain
independent and all pool/observer/provider regressions pass locally.
