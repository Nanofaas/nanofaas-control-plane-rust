# D19: preserve full estimator bucket identity

Status: approved by the user on 2026-12-03 (reply: “ok” to the pending
D19 decision). The test-only estimator component is implemented and independently
verified ([review](2026-12-03-sync-estimator-root-review.md)); production gateway
integration remains pending.

## Observed Java defect

[Issue #294](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/294) records a reproduced
problem in the original `WaitEstimator`: its 31-slot ring keeps only 32 bits of
the bucket number. Old samples can become visible again after the tag and slot
wrap; the ordering check can also reject a new sample as older.

The [component diagnostic](../../tools/java-oracles/sync-window-wrap/README.md)
uses a positive 30 ns window to expose both problems without waiting. One
unchanged production source, zero stand-ins, JDK 25, supplied logical timestamps.
The same source blob is on the checked default branch. The final Java estimates
are `1.0` and `Infinity`; the intended sliding-window results are `Infinity` and
`1.0`. No default-window, whole-server or real HTTP failure is claimed.

## Approved Rust behavior

Use full bucket identities in the fixed 31-slot rings, with the existing bounded
state count and count saturation. Keep the existing per-function/global fallback,
window normalization, monotonic timestamp handling, maintenance and all normal
oracle behavior. Do not copy the lossy 32-bit identity optimization or add new
configuration restrictions to mask the defect.

This fits the proposed simple mutex-protected estimator: it needs no Java CAS
retirement protocol, new dependency or per-dispatch history. Exact Rust layout
and memory cost will be measured during implementation; no footprint reduction
is promised by this correction. Storage remains fixed per retained function,
with the same state-table limit.

The observable difference is confined to incorrect estimates caused by truncated
bucket identities. A subsequent admission decision may therefore differ from
Java in those cases. SDKs, defaults, scheduler policies and public configuration
keys stay unchanged. Because this corrects observable compatibility behavior,
AGENTS.md reserved the decision for the user. The approval authorizes this
correction; other observable deviations still require separate review.
