# Application outcome counters — progress

Date: 2026-12-03. Baseline Java `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Native start `808688966b151bad3b4b7903f7f41a8b2041f24a`. This increment adds the
four scalar outcome counters from the
[outcome-counter plan](../superpowers/plans/2026-12-03-outcome-counter-integration.md).
It does not close M3, add timers/histograms/ADVANCED work, or implement offload.

## Implemented counters

| Metric | Ownership / hook |
|---|---|
| `function_success_total` | Fixed cell on the active capacity generation. Active `conclude_attempt` terminal selection: success when the selected answer is `Success`; generation-fenced. |
| `function_error_total` | Same cell group. Active `conclude_attempt` terminal selection when the answer failed; also `refuse_retry`, `conclude_retry_refusal`, and administrative `sweep_at`. Generation-fenced. |
| `function_cold_start_total` | Same cells. Normal final completion with `answer.cold_start` true; skipped for retry-exhaustion/refusal, administrative expiry and deferred offload (`NO_ATTEMPT`). |
| `function_warm_start_total` | Same cells. Normal final completion with `answer.cold_start` false, including warm physical-input refusal and callback-before-dispatch; skipped on the same `NO_ATTEMPT` paths. |

All four are exported with the existing `function` label in every compiled
profile and every composition; eager zero series, idempotent update, removal and
re-registration zeroing are unchanged. No new endpoint, config, dependency or
default module.

## Source-to-native event map

- **Normal success/error**: `AttemptCompletion.completeUnderLock` selects the
  final answer; `ExecutionCompletionHandler.completed` records success/error and
  cold/warm (`AttemptCompletion.java:115-138`,
  `ExecutionCompletionHandler.java:136-164`). Native terminal branch in
  `conclude_attempt` (`invocation.rs:1954-2011`), using the selected
  `terminal_answer` and `answer.cold_start`.
- **Max-retries exhaustion**: not retryable, falls through to normal final
  completion; the final attempt's cold metadata is preserved. Native
  `retryable` false (`invocation.rs:1838-1839`), normal terminal branch.
- **Retry due at/after lifetime**: normal final completion with this attempt's
  cold metadata (`AttemptCompletion.java:98-113`). Native
  `retry_fits_lifetime` false (`invocation.rs:1846-1848`).
- **Retry publication false/exception, profile/slot/generation refusal**:
  `concludeExhaustedRetry`/`retryExhaustedUnderLock` records the preceding error
  with both timing markers `NO_ATTEMPT` (`AttemptCompletion.java:214-262,280-283`).
  Native `refuse_retry` (`invocation.rs:2217-2285`) and
  `conclude_retry_refusal` (`2456-2523`) record error only, no cold/warm.
- **Approved D18 retry-input preparation failure**: Java throws before
  `retried` and never settles, so source emits no completion. Native D18
  (`invocation.rs:1860-1862`) concludes with the preceding error; this records
  **error only**, a deliberate native divergence, not source parity.
- **Physical-input warm refusal (`INPUT_CAPACITY_EXHAUSTED`)**:
  `AttemptCoordinator.failInputPreparation` uses `DispatchResult.warm`
  (`AttemptCoordinator.java:165-177`); error + warm even without transport
  submission. Native direct `begin_attempt` and queued `prepare_queued_attempt`
  refusals feed the same `conclude_attempt`.
- **Callback before dispatch**: callback results are wrapped warm
  (`ExecutionCompletionHandler.java:98-107`); native callback answers have
  `cold_start:false` (`api.rs:1642-1681`). Success/error + warm; a retryable
  failure prepares a retry first and does not conclude yet.
- **Callback before physical drain**: the callback wins the record; the later
  transport answer is ignored. Native `record.completed` returns `Ignored`
  (`invocation.rs:1834-1838`); one observation only.
- **Duplicate/stale callback**: attempt mismatch or already terminal returns
  `Ignored`; no observation (`AttemptCompletion.java:84-94`).
- **Queue expiry/removal/rejection**: `ExecutionStore.concludeQueued` settles
  only; the store `terminal` listener records timers, not `completed`
  (`ExecutionStore.java:201-243`). Native `conclude_queued_terminal` is
  deliberately not instrumented.
- **Administrative expiry**: `OutOfBandConclusions.handleAdministrativeExpiry` →
  `settleAndCount` → synthetic warm `NO_ATTEMPT` → error only
  (`OutOfBandConclusions.java:99-137`). Native `sweep_at` records error only;
  the observation is pushed even with zero waiters (`invocation.rs:2853-2857,
  2889-2904`), pinned by a component test.
- **Function retirement**: `publishFinalCompletion` is generation-fenced and the
  removed meters are absent; no counter. Native `retire_function` is not
  instrumented.
- **Shutdown, admission cleanup, fresh publication failure**: no active
  completion is selected; no outcome counter. Source-inferred from
  `abandonAdmission`/`ExecutionStore.remove`; native leaves these paths
  uninstrumented.
- **Offload success/failure**: deferred until the actual module exists. Java
  would record success/error with `NO_ATTEMPT`; not implemented here.
- **Native-only paths**: `EXECUTION_MODE_UNAVAILABLE`/`LOCAL_INPUT_MISSING` and
  `RetryStart::Expired` have no exact Java equivalent. If reached, the generic
  terminal path would record error+warm; `RetryStart::Expired` lets maintenance
  conclude `EXECUTION_EXPIRED` error-only. These are documented as native scope,
  not claimed parity.

## Semantics preserved

- `NO_ATTEMPT` skips cold/warm; `NOT_MEASURABLE` still counts. Native derives
  the disposition explicitly rather than inferring warm from the archived answer.
- Warm physical-input refusal counts warm without dispatch; the component test
  also asserts `function_dispatch_total` stays zero.
- Max-retries exhaustion and retry-due-after-lifetime preserve the final
  attempt's cold result; retry publication refusal/D18/admin expiry do not.
- Success/error/cold/warm are generation-fenced, unlike name-scoped
  enqueue/dispatch/timeout. `record_completion_if_generation` checks the
  immutable logical id and increments atomically under the capacity entry mutex,
  the accepted `retry` authority. Java checks the generation and then looks up
  meters separately; in the narrow re-registration window Java could attribute
  to the replacement while native drops the stale sample. This stricter fence is
  intentional and documented, not emulated.
- Exactly-once uses the existing `record.completed`/single-terminal-transition
  authority. No new persistent per-execution flag, history map, timestamp or
  per-dispatch clone. The name already cloned for `publish_terminal` is moved
  into the observation; the sweep moves the expired record's name.
- Observer failure semantics: native counter recording is infallible under the
  entry mutex and cannot disturb completion; source `bestEffort` logging is not
  reproduced because there is no fallible observer.

## Files

- `crates/control-plane/src/capacity.rs` — four fixed cells, `StartKind`,
  `CompletionObservation`, atomic `record_completion_if_generation`, lifecycle
  unit tests.
- `crates/control-plane/src/management.rs` — four families in the existing
  profile-neutral application exporter.
- `crates/control-plane/src/invocation.rs` — hooks in `conclude_attempt`,
  `refuse_retry`, `conclude_retry_refusal`, `sweep_at`; D18/admin/stale/saturated
  component assertions.
- `crates/control-plane/tests/m3_application_counters.rs` — real HTTP/process
  tests for active/passive distinctions and lifecycle.

No scheduling, transport or input-ownership behaviour was changed.

## Checks actually run (local, locked/offline)

`cargo fmt --all -- --check`: exit 0.

Clippy (`cargo clippy -p nanofaas-control-plane --lib --tests -- -D warnings`),
exit 0 for each composition: core, `async-queue`, `sync-queue`, both.

Library tests (`cargo test -p nanofaas-control-plane --lib --quiet`):

- core: 448 passed, 0 failed, 1 ignored (449 run).
- `async-queue`: 469 passed, 0 failed, 1 ignored (470 run).
- `sync-queue`: 469 passed, 0 failed, 1 ignored (470 run).
- both: 482 passed, 0 failed, 1 ignored (483 run).

`m3_application_counters` real HTTP tests:

- core: 6 passed, 0 failed.
- `async-queue`: 9 passed, 0 failed.
- `sync-queue`: 10 passed, 0 failed.
- both: 11 passed, 0 failed.

Focused existing regressions, all 0 failed:

- `callback_ownership_review` (core): 4 passed.
- `cold_start_archive` (core): 3 passed.
- `retry_scheduling` (core): 12 passed.
- `retry_callback` (core): 13 passed.
- `retry_ownership_review` (core): 9 passed.
- `m3_async_queue` (`async-queue`): 24 passed.
- `m3_sync_queue` (`sync-queue`): 13 passed.
- `m3_queue_metrics` (`async-queue`): 10 passed.

The new HTTP cases cover: LOCAL warm success, EXTERNAL cold success, EXTERNAL
warm error, max-retries-exhausted final cold error counted once, sync-gateway
retry publication refusal error-without-start, queue expiry passive/no outcome,
callback-before-dispatch warm with suppressed dispatch, callback-before-physical-
drain counted once despite a late transport failure, duplicate/stale callbacks,
warm physical-input refusal without dispatch, and DELETE/re-register fencing of a
late completion. Component tests cover D18 error-only, administrative expiry
error-only with zero waiters, profile-refused/saturated retry refusal error-only,
and stale-generation fencing.

## Red/green note

No separate pre-implementation test red was captured. The first compile after
adding the new API failed with `E0499` while the completion observation was
being carried out of the invocation borrow (fixed by capturing the generation
before `publish_terminal`); the new tests were then added and passed on the
implemented hooks. This is reported as the actual sequence, not as a
test-first red.

## Limitations / review pending

- Timers, per-path completion timers, histograms and ADVANCED profile parity
  remain required later. The later slice needs a single exactly-once terminal
  notification (including passive queue expiry/removal/rejection and admin
  expiry) emitted outside the invocation lock; the scalar counters intentionally
  do not use a generic `publish_terminal` hook.
- Offload hooks are deferred until the module exists.
- DEPLOYMENT/`EXECUTION_MODE_UNAVAILABLE`, `LOCAL_INPUT_MISSING`, the Java
  input-preparation `Error` path, and native `RetryStart::Expired` have no exact
  cross-language counterpart; they are documented as native scope.
- The original exporter probe proves names/types/lifecycle/profile only. The
  14-row retry observer probe proves notification order/payloads but does not
  wire concrete `Metrics` or the store terminal observer. Neither proves full
  Java HTTP event placement.
- The warm-input-refusal HTTP test is gated to `async-queue` because the
  sync-only artifact returns 501 for `:enqueue`; this is a test-surface limit,
  not a counter behavior gap.
- Root review and independent child-process/full-matrix acceptance are pending.
  No commit or push was made.

## Root acceptance

Accepted after independent hook/ownership review, two deterministic expiry tests
and the stable-source full feature/Clippy/HTTP/SDK matrix. The checks above are
historical implementer handoff counts. Final evidence is in the
[root review](../reviews/2026-12-03-outcome-counter-root-review.md) and
[verification JSON](m3-outcome-counter-verification.json). Root added no functional
correction, only a moved-name comment clarification and independent tests.
