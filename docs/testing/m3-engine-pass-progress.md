# M3 Task 3a2 scheduler engine admission/pass/lifecycle

2026-12-02. **Private and test-only; implementation baseline `3e67960`.** This is not a
delivered queue module, not M3 completion and not production binary content. M2 remains
open. D15 is resolved by retaining the existing limits; disk-backed asynchronous payloads
remain a future option only.

## Independent review and acceptance

Codex reproduced five failing regressions before returning the implementation to
DeepSeek: an expired READY ticket escaping the 64-ticket reap, a deadline crossed
during acquisition, a claim stranded by an expiry callback panic, and missing
rejection notification after submit/release panics. The same five tests pass after
the corrections. The expiry burst and acquisition deadline checks cover both indexes
on the final implementation; the original failing run stopped at the first strategy.

Final independent checks: **693 workspace tests passed, zero failed, three pre-existing
ignored**, including **43 engine tests**; workspace Clippy, formatting and the contract
inventory passed (40 cases / 15 scenarios / 72 configuration keys). All **262 SDK
file hashes are unchanged**. This accepts the private pass foundation only. Source
and local evidence hashes are in [the verification record](m3-engine-pass-verification.json).
No new SDK process probe, footprint measurement or production queue claim follows.

The Java reference probe has 24 ordinary observations and four diagnostics; these
are not an automated cross-language match of the entire engine. The expiry defect
was reported as [Java issue #291](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/291).

## Scope and sequencing

User D16 **retains hot scheduler switching**. This pass increment excludes the worker and
hot switch only as sequencing, not as a user decision: **Task 3a3 (worker/`Notify`/park)
is next, and Task 3a4 (hot switching) is required**. No runtime wiring is delivered here.

This increment implements a callable, synchronous bounded pass and its idle budget, not a
worker. There is no scheduler thread, `Notify`/park ownership, `start`/`close`, epoch,
index rebuild, switch observer or worker start/stop. The two accepted index policies
(`per-function`, `shared-queue`) are an immutable constructor choice. There is no public
feature, route, configuration key, runtime wiring, Cargo change or SDK/Java edit.

The root-owned independent regressions in
`crates/control-plane/tests/support/scheduler_engine_root_review.rs` and their
`#[cfg(test)]` include in `lib.rs` were installed by the root and were **not edited** by
this assignment. The root-owned plan/spec/roadmap/review/oracle files were also left
untouched. A concurrent `docs/ROADMAP.md` working-tree edit was not made here.

## Files

- New `crates/control-plane/src/scheduler_engine.rs` (private, `#[cfg(test)]` only).
- `crates/control-plane/src/lib.rs`: `#[cfg(test)]` module declarations only, including
  the preserved root-review include.
- New `crates/control-plane/tests/support/scheduler_engine.rs` (38 focused tests).
- `crates/control-plane/src/capacity.rs`: two allocation-free locked reads,
  `is_active(generation)` and `can_dispatch(generation)`; `can_dispatch` now matches only
  the current generation (O(1), no draining-map scan), preserving accepted semantics.
- This progress document.

No `Cargo.toml`, `build.rs`, `IMPLEMENTED_MODULES`, public API, production module,
manifest, SDK or Java checkout was changed.

## Root-review regressions fixed

The root review reported **0 passed / 5 failed** on the installed regressions. All five
are fixed:

1. **Expired READY tickets beyond the 64-per-pass reap never dispatch.** A selected
   ticket's queue deadline is checked before claim; a fresh deadline is checked after the
   authoritative lease acquisition and before commit. A crossed deadline aborts the
   provisional claim, releases the lease outside the gate, and leaves the ticket for the
   next bounded reap. The 64-ticket reap cap is unchanged.
2. **ClaimGuard covers expiry notifications.** The guard is created immediately after
   selection and before any callback, then transferred into `carry`. Expiry notifications
   use a small batch helper that catches each callback panic, attempts all callbacks
   outside the gate, and resumes the first panic after the batch; the guard then aborts
   the selected claim. The same batch helper is used for `remove_all_for`,
   `remove_execution` and `dispose` removed batches.
3. **Submit panic and lease-release panic still notify rejection.** A panicking `submit`
   is caught; the lease unwinds/releases its slot; `rejected` is notified; `FinishGuard`
   settles the reservation; the original submit panic is resumed. A normal `Err` submit
   whose lease-release callback panics still notifies `rejected` after accounting and
   resumes the release panic. This is a minimal catch boundary, not a double-panic
   guarantee.
4. **Capacity readiness is current-only.** `can_dispatch` checks the current generation
   and its dispatchability directly, matching `is_active`; retired draining generations
   were never ACTIVE and are not scanned.
5. **Test-fixture cycles removed.** Support-test hooks that re-enter the engine now hold
   `Weak` engine references instead of strong `Arc` captures. A destruction test asserts
   the engine is released after the harness drops. This is a test-fixture cleanup claim,
   not a production leak claim.

## Implemented contracts

- `enqueue` validates a positive per-name cap, refuses a disposed engine or stale
  generation before recording cap metadata, records the latest cap even when the
  global/per-name reservation check refuses the entry, performs the global + per-name
  check atomically under the gate (old generations included), preserves an existing
  payload on duplicate refusal, and returns the rejected owned entry unchanged.
- Exactly one ready/delayed location per pending ticket; future tickets never enter the
  ready index. Delayed promotion adds to the index before removing from the delayed set.
- Each pass reaps at most 64 due queue deadlines, promotes at most 64 delayed tickets,
  and selects/claims at most one. Expiry wins equality with eligibility; the deadline
  reap runs before promotion/selection. Ready tickets whose deadline was not reached by
  the bounded reap are skipped rather than dispatched.
- A claim retains its reservation through `Claimed` and `Submitting`. The authoritative
  lease is acquired outside the gate. A lost claim after acquisition releases the lease
  outside the gate without submit; a capacity denial aborts the claim and blocks the
  generation until `signal()`; a lifecycle acquisition failure aborts the claim and
  yields the next selection to other runnable work, falling back to the same generation
  when nothing else is runnable.
- Commit rechecks existence and monotonic eligibility under the gate, including the queue
  deadline. Submit runs outside. `finish_submit` always retires the reservation, execution
  lookup and deadline bookkeeping; a successful submit may retain its lease beyond that
  release.
- `remove` withdraws pending/claimed but never submitting; `remove_all_for` scans and
  removes under one gate and clears the name cap; `remove_execution` finds a retry
  published while an earlier attempt was submitting and leaves submitting work to the
  lifecycle; `dispose` permanently refuses admission and removes pending/claimed.
  Owned entries and callbacks are delivered after the gate is released.
- `mark_draining`/`clear_draining` plus best-effort drain listeners fire once when a
  per-name reservation count reaches zero; listeners run outside the gate, and
  `clear_draining` prevents retiring a replacement registration's meters.
- Snapshots report pending/claimed/submitting/delayed/per-generation under the gate.
  Unlike Java's lock-free advisory fast path, these native counts are exact.
- Idle budget: 500 ms with no pending work, 50 ms otherwise, shortened by the next due
  deadline/delay, rounded upward to milliseconds and at least 1 for sub-millisecond
  events. `signal()` clears blocked generations; worker-timeout clearing belongs to 3a3.
- Time uses `std::time::Instant` tickets and a small injected `now` callable. A controlled
  monotonic clock test covers the defensive backward-clock eligibility recheck and the
  deadline-crossing-during-acquire regression.

## Lock ownership

One `Mutex<EngineState<T>>` is the gate. It owns `PendingWorkStore<Arc<T>>`, one closed
enum over the two accepted indexes, the deadline/delayed sets, the execution-ticket
lookup, blocked/yielding generations, per-name caps and the draining set.

The only second lock taken while holding the gate is a capacity-registry entry read
(`is_active`/`can_dispatch`). Capacity listeners and lease-release callbacks fire only
after the registry entry lock is released. The tests demonstrate this with a real
generation lease whose release callback calls `signal()`, a capacity listener racing
`pass()` under a bounded channel timeout, and submit/drain callbacks that re-enter the
engine. No lease acquisition, submit, lifecycle callback or payload drop happens under
the gate: owned entries are moved out of the gate and dropped/delivered after unlock.
`ClaimGuard` is created immediately after selection (before any expiry callback) and
covers abort/yield cleanup; `FinishGuard` always settles a committed reservation on early
return or unwind.

## RED/GREEN evidence

- Original implementation RED against compiling stubs: **0 passed / 34 failed**; raw
  output retained at `.local/m3-engine-pass-agent-red-raw.txt` (not versioned).
- Root-review RED against the installed regressions: **0 passed / 5 failed**; raw output
  at `.local/m3-engine-root-red.txt` (not versioned).
- The own support suite grew from the 34-test RED run to 38 tests: three were added after
  the original RED for blocked-until-signal, capacity/gate lock-order and duplicate
  admission, and one was added in this fix round for fixture destruction. After the
  fixes, the focused engine filter (38 own tests plus the five root regressions) reports
  **43 passed, 0 failed** (306 filtered).

Commands run from `/home/michele/projects/nanofaas-rust` with the inherited toolchain
(direct `cargo`, no source/env wrapper):

```
cargo test -p nanofaas-control-plane --lib --locked --offline scheduler_engine
cargo test -p nanofaas-control-plane --lib --locked --offline
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo fmt --all -- --check
```

Results: **43 focused tests passed, 0 failed**; **348 library tests passed, 0 failed,
1 pre-existing ignored TLS probe**; Clippy and fmt exited 0. The baseline library run
before this increment was 305 passed + 1 ignored. These are the agent checks; Codex additionally ran the full workspace as recorded
above. Separate SDK-process/TLS-specific probes and footprint measurements were not
repeated for this cfg(test)-only increment.

Artifact SHA-256:

- `crates/control-plane/src/scheduler_engine.rs`:
  `59245ed147443a4859c629f8a3947cf543fbed5a2618f940dc1a280727b5962a`
- `crates/control-plane/tests/support/scheduler_engine.rs`:
  `7253cb76778b7b37b306529be2787f04da7b5a402dd1775a69e7cea1cbfb5ac0`
- `crates/control-plane/src/capacity.rs`:
  `bfb8651ccdc780d79f4e20a0d852307281914ae88b5cd9399beafe09b2f041dd`
- `crates/control-plane/src/lib.rs`:
  `c55f54383cce8cf944d3570384975c274c57cda6524d3ba99f6a9da73fa23e7e`
- Root-owned `crates/control-plane/tests/support/scheduler_engine_root_review.rs`
  (unchanged by this assignment):
  `3a23da906b9a1aef71534aa4329292e4145e453d6a4d769f4fb019d48e3f78aa`

## Native adaptations and unresolved discrepancies

- Java `EngineReadiness` is a separate in-gate observation. Native uses the permitted
  `CapacityRegistry::can_dispatch` read. A generation at its concurrency limit is
  therefore not selected at all, so the blocked set is populated only when readiness
  observes dispatchable but authoritative acquisition returns `None` (the acquisition
  race). This matches the capacity-based readiness path in the source signal test; the
  Java dispatch tests use a mocked readiness that reports runnable while full and are
  not reproduced as-is. The native denial-hook tests cover the blocked-until-signal
  contract directly.
- Java `tick()` propagates a lifecycle acquisition throw. Native `pass()` returns
  `Result<u64, LifecycleError>`; the claim is aborted and the generation yields before
  the error returns. Submit failure is handled inside the engine: the lease releases its
  slot, `rejected` is notified, the reservation is finished, and the original submit or
  lease-release panic is resumed. A rejection-callout panic is caught by the same
  boundary; no double-panic framework is claimed.
- The payload is `Arc<T>` so the store, submit and callbacks can share ownership without
  cloning `T`; there is no production `InvocationTask` and no duplicate physical/input
  counter.
- The deadline set is ordered by `(deadline, sequence)` like Java, with ticket identity
  as a defensive tie-break. Legal tickets carry globally unique sequences from the
  caller's ticket source; no external compatibility claim is made for duplicate ticket
  identities or duplicate sequences.
- Java's illegal `finishSubmit` on a claimed-before-commit ticket leaves stale
  bookkeeping; the accepted native store ignores that transition (already recorded in
  the pending-store progress).
- No switch exists in this increment, so there is no epoch fencing or provisional-claim
  return. Task 3a4 must add that fencing around the claim/commit path.
- No worker exists in this increment, so there is no loop exception barrier, park
  timeout, wake sequence, `start`/`close`, join or full shutdown claim. Task 3a3 owns
  that lifecycle. `dispose` removes pending/claimed work and refuses admission but
  leaves submitting work to its lifecycle.

## Remaining work

Task 3a3: worker/`Notify`/park ownership and timeout clearing. Task 3a4: hot switching,
epochs, rebuild and observer (required, not deferred by the user). Then
public queue features, routes, configuration, OpenAPI, metrics and runtime wiring; queued
invocation ownership (Task 3b); full shutdown/close. No M3/M2 completion, module
availability, aggregate-heap or footprint claim is made here.
