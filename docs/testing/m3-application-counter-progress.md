# Application scalar counter integration — progress

Date: 2026-12-03. Baseline Java `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Native start: sync accepted at `a786103`, release acceptance `4242594`, exporter
probe tracked at `19fc13a`. This increment implements part of queue-plan Tasks 4/5.
It does **not** close M2/M3 and does not add outcome cold/warm/success/error
counters or timers.

The source-to-native event map is at
`.local/m3-application-counter-event-map.md` (ignored local evidence). It records
the exact Java callsites, D18 versus retry notification, generic publication
exceptions versus false returns, name-scoped versus generation-fenced events,
stale/warm attempts and caller timeouts.

## Implemented counters

| Metric | Type/label | Native ownership/hook |
|---|---|---|
| `function_enqueue_total` | counter, `function` | Fixed `ApplicationCounters` cell on the existing capacity generation. Fresh sync-gateway and engine publication success; retry publication success. Direct fresh attempts do not enqueue. Core direct retry acceptance counts as its scheduler publication. |
| `function_queue_rejected_total` | counter, `function` | Same cells. Fresh/retry false publication: sync gateway `Rejected`, engine full/stale refusal, absent active generation, early-full advisory. Generic sync arithmetic/identity `Refused` and generic retry internal failures are not counted. |
| `function_dispatch_total` | counter, `function` | Same cells. After a successful `begin_attempt`/`begin_queued_attempt` and before transport dispatch, for direct/queued/retry attempts. Suppressed/stale/callback-won/input-preparation-refused attempts do not count. Name-scoped. |
| `function_retry_total` | counter, `function` | Same cells. Recorded after preparation and generation check, before publication, matching Java `AttemptCompletion:56-60`. `record_retry_if_generation` checks the immutable logical generation against the current active lifecycle-owned entry atomically. D18 preparation failure does not count; profile/slot/generation publication false returns count retry only when the notification generation check passed. |
| `function_timeout_total` | counter, `function` | Same cells. The five `Err(_)` caller-budget branches in `api.rs` are centralized through `caller_timeout_response`. Closed channels, async enqueue and archived replays do not count. |
| `scheduler_switch_total{outcome}` | counter, `outcome` | Three fixed cells in `SchedulerEngine`, incremented after the gate is released and the outcome is fixed (same boundary as the switch observer). Lazy series: no outcome line before its first switch. Committed/noop/refused; refusal leaves active strategy and reservations unchanged. |

All application counters are stored on `CapacityState`, reset only by a new
generation install, preserved by idempotent registration/update, hidden
immediately on retirement, and zero on re-registration. Absent, standalone/unowned,
unpublished or failed installations do not create series. Accepted owned catalog
mutations still complete if their caller is cancelled; the existing lifecycle
authority remains responsible for publication. There is no second name/history
map or persistent per-execution metric state. Dispatch borrows the existing
ownership name; one temporary name copy carries retry observations outside the
invocation monitor.

## Files

- `crates/control-plane/src/capacity.rs` — `ApplicationCounters`,
  `ApplicationMetric`, name-scoped recording, atomic generation-fenced retry
  recording, always-compiled snapshot; lifecycle unit tests.
- `crates/control-plane/src/invocation.rs` — retry observation after preparation
  and generation check, outside the invocation monitor; direct retry enqueue
  observation; dispatch observations in direct and queued attempt spawn; unit
  tests for prepared/saturated/profile-refused/stale retries.
- `crates/control-plane/src/api.rs` — fresh enqueue/rejection hooks; centralized
  caller-timeout accounting.
- `crates/control-plane/src/management.rs` — core-build application exporter;
  lazy switch-outcome exporter; helpers un-gated for core; lazy-series unit test.
- `crates/control-plane/src/scheduler_engine.rs`, `crates/control-plane/src/queue.rs`
  — fixed switch-outcome cells and runtime snapshot accessor.
- `crates/control-plane/tests/support/scheduler_switch.rs` — lazy/committed/noop
  cell test and refused-cell assertion in the existing refusal regression.
- `crates/control-plane/tests/m3_application_counters.rs` — HTTP regressions
  against in-process test servers for core and queue builds. Independent child
  process coverage is in `scripts/check_application_counters_local.py`.

The only retry-path ordering adjustment is that a queued D18 preparation attempt
now happens before a profile/generation/slot refusal counter decision, matching
Java's prepare-before-publication order. Terminal/scheduling outcomes are
unchanged; the retained reader is dropped on the refusal path.

## Implementer handoff checks (local, locked/offline)

These counts describe the DeepSeek handoff before the root simplification.
The root final matrix is recorded separately after completion.

- `cargo test -p nanofaas-control-plane --lib`
  - no features: 447 passed, 0 failed, 1 ignored.
  - `async-queue`: 468 passed, 0 failed, 1 ignored.
  - `sync-queue`: 468 passed, 0 failed, 1 ignored.
  - both: 481 passed, 0 failed, 1 ignored.
- `cargo test --test m3_application_counters`
  - no features: 2 passed.
  - `async-queue`, `sync-queue`, both: 3 passed each.
- Existing targeted regressions:
  - `m3_queue_metrics` (`async-queue`): 10 passed.
  - `m3_sync_queue` (`sync-queue` and both): 13 passed each.
  - `m3_async_queue`: 24 passed (`async-queue`), 22 passed (both).
  - `observability` (no features): 6 passed.
  - `retry_scheduling`, `retry_callback`, `local_dispatch`: 12, 13, 9 passed.
  - `retry_ownership_review`, `management_capacity_review`,
    `input_references_review`: 9, 2, 3 passed.
- `cargo fmt --all -- --check`: clean.
- `cargo clippy -p nanofaas-control-plane --lib --tests -- -D warnings`: clean
  for no-feature, `async-queue`, `sync-queue`, and both.

## Remaining limits / explicitly tracked residue

- No `function_success_total`, `function_error_total`,
  `function_cold_start_total`, `function_warm_start_total`, timers or
  histogram/profile work in this batch. `completed`/`terminal` remain distinct;
  no generic terminal hook was added.
- `scheduler_switch_total` exists only where the queue/engine runtime exists;
  there is no public switching route (M5). The no-feature core build has no
  engine runtime, so no switch series there.
- Existing path counters (`function_admitted_total`/`refused`/`replayed`) and
  workload/sync gauges retain their current queue-feature-scoped availability in
  a no-module core. This batch adds the five application counters to the core
  build but does not claim full core observability parity.
- ADVANCED remains unsupported; BASIC/SOAK scalar counters are profile-neutral
  and emitted in both.
- The original exporter probe proves names/types/lifecycle/profile, not runtime
  event placement. The native tests above pin the chosen hooks; root must review
  the event map and lock/ownership ordering independently.
- No child-process binary/SDK/full-feature matrix was run here; root owns final
  acceptance. No commit or push was made.

## Root acceptance

Accepted after root ownership/allocation simplification and the independent
feature/Clippy/child-process/SDK matrix. See
[the root review](../reviews/2026-12-03-application-counter-root-review.md) and
[exact verification evidence](m3-application-counter-verification.json). The
implementer checks above remain historical handoff results, not final counts.
