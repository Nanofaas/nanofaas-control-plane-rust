# D27 — Kubernetes global pool limit arithmetic

Status: approved by the user on 2026-12-04; implemented and independently accepted in the private provider composition; [review](2026-12-04-kubernetes-private-provider.md),977 core tests passed/1 ignored. Public integration remains open. Java issue [#301](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/301).

The source-pinned [four-case Java proof](../../tools/java-oracles/k8s-pool-limit-overflow/README.md)
executes the original pool after evaluating the provider expression. With two
endpoints, increasing per-Pod concurrency from 1073741823 to 1073741824
collapses the global cap from 2147483646 to 1. This is signed int overflow.
The full provider/API runtime is not executed; no production impact frequency
is claimed.

Compute the product in u64, capped to i32::MAX before conversion to
the existing usize pool limit. This retains Java's representable positive cap
and avoids architecture-dependent limits or a panic, with no additional state,
allocation, dependencies, SDK or input-validation changes. Inputs before the
signed overflow boundary are identical. The cap remains independent of the
outer function's concurrency gate; this proposal does not add a new limiter.

The initial private provider preserved Java wrapping arithmetic. Approval now
authorizes replacing it; the original Java evidence remains unchanged. Verification after approval: two endpoints at the boundary admit
the second lease, normal and exact-cap cases unchanged, per-Pod limits remain
independent and all pool/observer/provider regressions pass locally.
