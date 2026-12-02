# M3 Task 3b2 — Production capacity authority, Java direct admission

2026-12-02. Root-authorized plan after `f2b9ca6`. User D17: keep Java behavior if it
is not problematic. Codex selects the internal cleanup below to preserve name-based
admission without indefinitely retaining empty, unregistered capacity entries.
DeepSeek implements with explicit xhigh; root independently reviews and tests.

## Decisions and alternatives

Keep initial direct admission **by name**, retry admission **by logical generation**.
The earlier proposal to reject all stale initial identities is not adopted. A literal
copy of Java's indefinite unowned-entry retention is unnecessary for public admission
and conflicts with the edge goal. Instead, remove an unowned standalone entry after its
last physical lease drains. Registered active entries remain; old retired leases settle
only their own generation. No new public refusal, global cap, dependency or optional
module activation. SDKs and Java remain read-only.

The initial execution's logical identity is immutable even if the acquired physical
lease belongs to a replacement generation. Do not rewrite it to match the lease.
A real registration that finds a live standalone entry adopts that entry's generation
and retained count, as Java does. Do not install a fresh independent capacity bucket
beside an occupied standalone bucket: that would allow excessive concurrency.

## Architecture

- One `CapacityRegistry` shared by AppState/InvocationShared/catalog lifecycle is the
  sole physical-admission authority. Remove `InvocationInner.concurrency_by_generation`
  and `ConcurrencySlot`; use non-clone DispatchLease until actual transport drain.
- Move FunctionGeneration/GenerationError from test-only scheduler into existing private
  `generation.rs`; reuse accepted shared allocator and Java text predicate. Re-export
  from scheduler for accepted tests if useful. No new crate or duplicate value type.
- Capacity lookup/init/configure/acquire for direct admission occurs under ONE entry
  mutex acquisition. No observation gap between creating an empty entry and retaining
  its first slot, otherwise eager cleanup could manufacture a new 429 race.
- Final direct release prunes an empty current entry only if not lifecycle-owned; never
  removes an active registered entry or one with retained leases. All callbacks/final
  captured drops remain outside locks. Preserve previous retired-generation cleanup fixes.
- Add quiet lifecycle install/update and exact-generation retirement APIs. Install accepts
  the candidate's preallocated identity but, if a live standalone entry exists, adopts
  its identity, marks it owned and updates configured concurrency preserving retained
  count/effective-limit rules. Return chosen identity plus whether capacity opened.
  No callbacks in these methods. No fallible ID mint after disk commit.
- Registry candidates remain pure regarding live capacity. After durable save succeeds,
  under the registry commit mutex, install/adopt capacity, put the actual chosen ID into
  the candidate's record, and swap the visible registry. IDs are not serialized, so this
  internal adoption does not require another save. This must be infallible for validated
  records. Volatile mutations use the same registry mutex and ordering. PATCH preserves
  the registered identity. Never rebind an already admitted execution.
- Only available restored records get capacity, before listeners bind. Hidden unavailable
  recovery records retain their existing handling and get no dispatch capacity.
- Notify listeners after ALL outer locks are released. Preserve owned serial catalog
  transactions, cancellation behavior, failed-save isolation and fail-closed uncertainty.
- Prefer a capacity-backed implementation of existing GenerationGate for production,
  using an allocation-free `(name,id)` active lookup. This mirrors Java's generation
  authority and removes the invocation->registry lock edge. Keep existing test gate seam;
  fixtures needing physical slots install explicit fixture generations, no hidden runtime
  fallback or second counter. If retaining RegistryGate is materially simpler, explain
  and prove its lock graph; no registry->invocation edge allowed.
- Diagnostic `concurrency_by_generation` is derived from capacity active+draining held
  counts, omitting zero entries, after releasing invocation state. It is not a second
  authority or an atomic snapshot of all resource classes.
- No production scheduler/worker/listener-to-engine integration in this slice. No queue
  feature or public route becomes available. Future queue listener lifetime uses Weak.
  Gate unused queue-only helpers narrowly as test-only if needed for Clippy; no blanket
  dead-code allowance or premature Cargo feature.

## Files

`generation.rs`, `scheduler.rs` mechanical identity move, `capacity.rs`, `invocation.rs`,
`registry.rs`, `state.rs`, `catalog_coordinator.rs`, `lib.rs`; focused new internal tests
and HTTP integration tests for direct race/limits. Minimal fixture adaptations only.
Progress: `docs/testing/m3-production-capacity-progress.md`.
Root owns roadmap/spec/plans/reviews/oracles/verification and independent regression files.

## Meaningful RED then GREEN

- Name-based initial dispatch after removal and after replacement; immutable old logical
  identity; retries cannot attach to a replacement. No unconditional stale-initial 429.
- Atomic standalone create+acquire versus last release, no spurious refusal due to cleanup.
  Repeated unregistered late admissions drain to zero capacity entries (no RSS claim).
- Registration adopts an occupied standalone identity/count and enforces the registered
  limit; final release keeps the newly registered entry. Both acquire/register race orders.
- Configured PATCH lower/raise affects future acquisition/retry, preserves held slots and
  throttled effective limits; timeout-only/no-op changes do not reset capacity.
- DELETE/recreate old physical lease drains without debiting replacement; callback settles
  logical work but keeps physical capacity until transport ends; input-open refusal cleans up.
- Durable save failure/uncertain commit has no premature capacity change; cancelled mutation
  caller cannot skip postcommit effects; available restore before bind, hidden records none.
- Deferred listener reentry can read registry and invocation state without deadlock; use
  real thread/channel bounds for synchronous mutex deadlocks (Tokio timeout alone cannot
  interrupt a blocked runtime thread). Production lock graph documented with actual sites.
- Shutdown joins physical work and diagnostic held-count map drains; registered idle entries
  need not disappear before owning AppState is dropped. Existing private engine/worker/
  switch, pool, catalog, callback, input and idempotency regressions remain intact.

Do not invent RED or claim all listed cases already reproduced. Use source and actual
Java registry observations in the root prep files; full Java HTTP reproduction has not
run. If public name-based compatibility cannot be preserved safely, report the concrete
failure before changing policy; continue unaffected work.

## Verification

Focused tests; full workspace locked/offline; Clippy all targets with warnings denied;
fmt; source inventory; SDK262 unchanged. Root rebuilds core and executes existing local
HTTPS, TLS deadline, Python/Rust SDK retry/callback/keyed and CLI/metadata checks. No VM,
remote application test, new dependency or release-footprint claim. No commit/push by agent.

## Acceptance

Accepted after independent review on 2026-12-02: 768 workspace tests, local
HTTPS/TLS/SDK/CLI/catalog checks and unchanged SDK262. Root removed the forwarding
gate adapters, reproduced and verified the catalog notification-lock correction,
and checked cancelled-save adoption, logical/physical identity and PATCH limits.
See [evidence](../../testing/m3-production-capacity-progress.md). Queue ownership
and engine integration remain the next increment; this does not close M3.
