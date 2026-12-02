# M3 Task 3a4 — private hot scheduler switching

2026-12-02. **Private and test-only; baseline `5451cb5` (accepted private pass + worker).**
This is not a delivered queue runtime, not M3 completion and not production binary content.
M2/M3 remain open. D16 retains hot switching; the HTTP runtime-config switch endpoint remains
M5. No Cargo dependency/feature, public route, SDK, Java or NanoLab change is delivered here.

## Scope

One shared engine and pending store, one caller-owned worker and the two closed index
choices remain unchanged. The switch is a synchronous engine operation: it validates and
rebuilds under the engine gate, atomically replaces `(strategy, index, epoch)`, and leaves
acquisition/submit/observer work outside the gate. There is no `StrategyRegistry` factory,
plugin framework, volatile `AtomicArc` publication or second engine. The worker code was not
changed; switches use the existing `signal`/wake seam.

Root independently reviewed the implementation and corrected observer destruction.
This private increment is accepted; runtime integration remains open.

## Files

- `crates/control-plane/src/scheduler_engine.rs`: closed switch types/errors/observer,
  `ActiveScheduler`, epoch-bearing claims/guards, epoch-aware claim restore, rebuild, and
  switch wake/observer plumbing.
- `crates/control-plane/src/lib.rs`: `#[cfg(test)]` include for the switch suite.
- New `crates/control-plane/tests/support/scheduler_switch.rs` (20 focused tests).
- New `crates/control-plane/tests/support/scheduler_switch_root_review.rs` (4 root tests).
- This progress document and verification record.

## Java source and observation basis

The pinned Java source was re-read for `switchTo`, `prepare`, `abortClaim`, `Claim`,
`ActiveScheduler`, `SchedulerSwitchException`, `SchedulerControl`, `StrategyRegistry`,
`SchedulerEngineSwitchTest` and `SchedulerSwitchRaceTest`. The 24 rows in
`tools/java-oracles/engine-switch-results.tsv` (provenance
`engine-switch-provenance.json`) were read before implementation: both directions,
delayed/equal-deadline preservation, claim invalidation/restoration, away-and-back,
committed-submit independence, retry publication, cap/no-op/refusal, controlled-nanos
timeout, observer isolation and invalid-target behaviour.

The native tests reuse the observable contracts where meaningful. They are not a full
cross-language match and do not claim worker, HTTP, native-capacity or wall-clock benchmark
parity.

## Switch transaction

- The active value is one `ActiveScheduler { strategy, index, epoch }` under the existing
  gate. A switch validates the target by the closed `StrategyKind` enum, then builds the
  candidate entirely under the gate from `snapshot_pending()` in stable sequence order.
- The cap check is `store.reserved_count() > 10_000` **before** the snapshot. It therefore
  counts pending, claimed, submitting and delayed reservations. Exactly 10,000 is allowed;
  10,001 is refused before a candidate index is built.
- `snapshot_pending()` excludes claimed/submitting tickets. Committed submits are unaffected; provisional claims are invalidated by epoch as described
  below. `finish_submit` later settles the actual submitting reservation. A
  retry published during submit keeps its own execution tracking.
- A candidate entry is excluded only when its ticket is a member of the engine's actual
  delayed set. It is **not** reclassified by `notBefore > now`, so more than 64 due-but-
  unpromoted delayed tickets stay delayed and keep the bounded 64-per-pass promotion path.
  Queue deadlines and delayed membership remain engine-owned and independent of the index.
- Candidate insertion uses the stable sequence snapshot, preserving equal-deadline ordering
  and ready/delayed membership in both directions.
- The monotonic 50 ms deadline is created **after** the snapshot and candidate creation and
  checked before each pending entry is processed, matching the source. This is a rebuild
  budget, not a hard end-to-end switch latency or full-gate-pause guarantee; the 10,000
  reserved cap separately bounds work. The native implementation does not claim a
  wall-clock benchmark from the controlled-clock oracle.
- On success the active triple is replaced once under the gate with `epoch.wrapping_add(1)`;
  the old index owns ordering metadata only and is dropped after the gate. On cap/timeout/
  preparation failure the old active pair, store, deadlines, delayed set, caps and
  reservations are untouched. The partial candidate is dropped.
- Committed and refused switches clear blocked generations and wake the worker after the
  gate. Same-strategy `NOOP` bypasses the cap and rebuild, does not restart the worker and,
  matching the source, does not clear blocked or wake. A future string parsing seam must
  validate unknown names before the gate and observer; the current closed enum makes an
  invalid target unreachable, so no silent fallback exists.
- The observer runs outside the gate after the outcome is fixed. Its duration starts before
  gate acquisition. A panicking observer is caught and cannot turn a committed switch into
  a failure or vice versa. Observer reentry is allowed; the outer call still reports its own
  outcome.

## Epoch fencing and provisional claims

- A claim carries the epoch of the index that selected it; its `ClaimGuard` carries the same
  epoch. A committed switch changes the epoch even when the strategy kind later returns to
  its previous value, so two switches away and back invalidate the old claim.
- After authoritative acquisition, the carry path rechecks the epoch (plus existence,
  `notBefore` and queue deadline) under the gate. An epoch mismatch aborts the claim back into
  the current ready/delayed index, releases the lease outside the gate and never submits.
- Acquisition `None`, `Err` and panic after a switch also restore the ticket exactly once
  into the current index. `None` additionally blocks the generation until a signal; `Err`
  and panic yield the next selection. A removal or dispose that wins during acquisition
  leaves no pending entry, so abort does not resurrect the ticket.
- Restore uses the current index's `add`/`delayed` path, as the source does. For same-
  generation/same-function work an older restored claim may therefore sit behind newer
  tickets already rebuilt into the candidate; it is still present exactly once and is
  selected by the index's normal order. The focused success test uses one outstanding claim
  to assert exactly-once restoration and lease release.
- Committed submits are absent from the candidate and are not invalidated by a switch.
  `finish_submit` removes only the actual submitting ticket; a retry published during the
  submit keeps its execution tracking and is removed by `remove_execution` exactly once.

## Lock ownership and wake

- The candidate rebuild runs under the one gate with no lifecycle callbacks, provider calls,
  payload drops or observer calls. The superseded index is dropped outside the gate.
- Observer state uses a separate small mutex, cloned before the callback; no gate or observer
  lock is held across the callback. Capacity reads remain the accepted leaf reads.
- Success/failure wakes use the existing worker `wake` sequence; there is no new event bus,
  shared stop state or extra worker. Test hooks and observers capture `Weak` engine
  references to avoid ownership cycles.

## Independent review and verification

Root review added four tests. The unchanged agent implementation produced **2 passed,
2 failed**: replacing an observer destroyed its captures while holding the observer mutex,
allowing destructor reentry to deadlock; a self-replacing observer's last capture could
panic after the notification catch boundary and escape after a committed switch.
The corrections move the replaced observer out before destruction and move the executing
observer into the existing catch boundary. No dependency or new abstraction was added.
The other independent tests verify the cap with 10,001 reservations including a claimed
ticket and 10,000 pending, and that a no-op during acquisition preserves the claim and
normal dispatch, in both directions.

Final root checks on the corrected source:

- Switch suites: **24 passed**, including all four independent cases.
- Full workspace: **742 passed, 0 failed, 3 pre-existing ignored**, 59 suite summaries;
  control-plane library: **397 passed, 1 ignored**. Includes engine and worker regressions.
- Workspace all-target Clippy with warnings denied, formatting and diff checks passed.
- Inventory: 40 contracts, 15 M2 scenarios, 72 configuration keys verified.
- SDK hashes: **262 checked, 0 changed, 0 missing**.

Commands use the local toolchain and locked/offline Cargo:

```bash
cargo test -p nanofaas-control-plane --lib --locked --offline scheduler_switch
cargo test --workspace --locked --offline
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo fmt --all -- --check
python3 -I scripts/check_contract_inventory.py --source ../nanofaas
```

[Verification record](m3-engine-switch-verification.json) records source and local evidence
hashes. The agent's compiling-stub RED (20 failures) is distinct from the independent
ownership RED (2 failures). No new SDK-process, dedicated TLS or footprint probe was run
for this test-only increment. The full workspace includes its normal process tests.

## Native adaptations and remaining boundaries

- **Preparation refusal is defensive/unreachable.** With the closed `IndexChoice` and a
  unique-id pending snapshot, candidate creation/add cannot fail, and there is no factory
  injection in production. `SwitchError::Preparation` exists for source-reason parity but is
  not reachable through the current API; no arbitrary failure factory was added.
- **No public string parsing yet.** The constructor and switch take `StrategyKind`; an
  unknown name cannot reach the gate or observer. The M5 runtime-config/HTTP seam must add
  validation before the gate and observer, without a silent fallback.
- **No-op wake semantics.** Same-strategy `NOOP` follows the Java source: no cap/rebuild,
  no worker restart and no blocked/wake. Committed and refused switches do clear blocked and
  wake.
- **Timing.** The 50 ms check is a pre-insertion rebuild budget created after snapshot and
  candidate creation, not a hard end-to-end or gate-pause bound. Observer duration is taken
  from the injected clock; it is not a wall-clock benchmark claim.
- **Claim restore ordering.** Restoring a provisional claim uses the active index's normal
  `add`; an older claim may be appended behind newer tickets already in the rebuilt
  candidate. This is source-equivalent and does not duplicate or lose the ticket.
- **No production capacity listener** is added. The worker wake path is reused; future
  composition still owns listener lifetime and must avoid duplicate registrations/cycles.
- **No runtime integration.** There is no `AppState` engine ownership, public switch route,
  configuration key, metrics surface, shutdown composition or invocation ownership; Task 3b
  and the M5 runtime-config work remain. No M3 completion, module availability, aggregate
  heap or footprint claim is made.

Next: Task 3b queued invocation ownership/integration, then the M5 runtime-config HTTP
switch seam. The private increment is accepted after independent review; production integration is next.
