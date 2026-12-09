# M3 sync-queue integration — progress evidence

Final status: accepted; see the independent verification and module acceptance
sections below. The following implementer handoff is historical evidence.

Handoff date: 2026-12-03. Baseline `bfeb994` plus the then-uncommitted sync-gateway candidate.
This is implementation and correction evidence, not final acceptance, not M3
closure and not a full Java HTTP parity claim. The pinned Java tree and the SDKs
were not modified; no default module or new dependency was added; nothing was
committed or pushed. The root-owned
[review](../reviews/2026-12-03-sync-queue-root-review.md) and `.local`
diagnostics are preserved unchanged.

## Corrected boundaries

- **Submit settlement sample.** `QueueDispatch::submit` now creates a scoped
  `SubmitSample` guard on entry and records the sync throughput sample when it
  drops. Every return path (stale, warm refusal, grant-send failure) and panic
  unwinding sample after the whole submit body — including a retry published
  synchronously by a warm callback — and before the engine's `finish_submit`.
- **Profile-scoped observer.** `QueueDispatch` receives the sync module only
  when the immutable admission profile is `SYNC_QUEUE`. `FUNCTION_QUEUE` and
  `DIRECT` tickets never write estimator samples. The module still exists in a
  `FUNCTION_QUEUE` runtime for diagnostics, but starts no maintenance task.
- **Maintenance cadence.** Replaced the Tokio interval (immediate first tick,
  fixed rate, skipped ticks) with an initial `sleep(500 ms)` followed by a fixed
  `sleep(500 ms)` after each completed `WaitEstimator.maintain`, matching Java's
  `scheduleWithFixedDelay(500 ms, 500 ms)`. The task holds only a weak owner;
  `close` aborts and joins it, and `Drop` aborts it when the last owner drops.
- **Arithmetic overflow.** The sync refusal counter was already gated on
  `SyncEnqueueError::Rejected` (not `Refused`). The unified admission preserves
  that, so an arithmetic/identity failure is a generic 500 with no sync reason
  counter and no admission/refusal counter. Fresh gateway ordering now computes
  the queue deadline before admission evaluation, matching Java
  `EngineSyncQueueGateway.doEnqueueOrThrow`; an overflow therefore wins over a
  policy refusal (verified by the `deadline-overflow-priority` process case).
- **Cancelled durable delete.** Estimator cleanup moved into the existing
  `InvocationShared::retire_function` queue hook, which the catalog coordinator
  runs inside its owned post-commit transaction. A caller cancelled during the
  accepted durable save can no longer skip it. The duplicate caller-side
  cleanup in `AppState::remove_function` was removed. Failed saves still remove
  nothing; existing owned transaction ordering and lock boundaries are preserved.

## Simplifications

- One `admit_queued` path now owns the execution record, grant channel, wake,
  execution context and coordinator publication. It branches only on the
  initial placement: direct lease for disabled fresh sync, the sync gateway, or
  the per-function engine. The two former helpers were deleted. Ordering
  fences are preserved: direct admission metric before its lease, queued reader
  before gateway/engine publication, generation resolved by name at
  publication while the record keeps its logical generation, and all rollback
  paths unchanged.
- Removed the redundant `sync_registered` capacity flag and the always-true
  `SyncQueueFunctionSnapshot.registered` field; the existing lifecycle-owned,
  active-phase authorities already gate the sync series.
- Reused `SchedulerEngine::reserved_count_total`; removed the duplicate
  `reserved_count_total_gate`.
- `SyncQueueRejectReason::label` is the single mapping for both the metrics
  series and the `X-Queue-Reject-Reason` header; `header_value` was removed.
- Inlined the one-field `SyncQueueSettings` into `SyncQueueModule::max_depth`.
- Startup parsing applies the eight `sync-queue.*` values directly to
  `Config.sync_queue`; the duplicate `ParseState` staging fields and finalize
  block were deleted. Explicit-key tracking already preserves CLI-over-env
  precedence.
- Updated stale comments (queue deadlines, maintenance cadence, estimator
  lifecycle).

## Tests actually run

Environment: local Rust toolchain (`cargo 1.100.1`), `--offline --locked`.
Every command below was run with its real exit status checked; no piped-tail
status was used as proof.

- `cargo check --all-targets` and `cargo clippy --all-targets`: clean for
  no-feature core, `async-queue`, `sync-queue` and both features.
- `cargo fmt --all -- --check`: clean.
- `cargo test --tests --quiet`:
  - core: 440 passed, 1 ignored (library) plus all integration suites pass;
  - async-only: 459 passed, 1 ignored plus integration suites;
  - sync-only: 459 passed, 1 ignored plus integration suites;
  - both features: 472 passed, 1 ignored plus integration suites.
- Promoted root fixtures (now compiled as child modules):
  - `queue::sync_submit_root_review` — 3 passed:
    `warm_retry_admission_does_not_observe_unsettled_submit_sample`,
    `function_profile_does_not_accumulate_sync_estimator_samples`,
    `canceled_durable_delete_clears_function_estimator_state`;
  - `sync_queue::sync_maintenance_root_review` — 1 passed:
    `maintenance_reaps_after_500ms_and_stops_after_join`.
- `.local/check_sync_queue_root.py --binary target/debug/nanofaas-control-plane
  --case all` on the combined-feature debug artifact
  `sha256:3e77860275abab12f1be53392ac828a4548c0fb6c53ba9c26068afc18b0a47b8`:
  all 9 cases passed (depth/key rollback, estimated wait, expiry live
  429/archive 200/GET timeout, door-specific headers, async depth counters
  without sync headers, disabled direct-origin queued retries with 64 and 2
  readers, and both deadline-overflow variants).
- `.local/check_sync_config_root.py` on the same artifact: 41 recorded Binder
  rows, 5 source Bean-Validation overrides, 4 precedence cases, all passing.

The promoted fixtures are copies of the root prototype files with unchanged
assertions and expectations; only rustfmt whitespace was applied. The fresh
queued-generation regression is now compiled for both queue features, so the
sync-only build exercises the same generation contract.

## Limitations

- The process/config evidence uses a local debug build, not a release artifact;
  no footprint, benchmark or soak claim is made.
- No Java HTTP-server comparison, no full SDK matrix and no root final
  acceptance run are claimed here. Root still owns the final
  feature/process/SDK matrix on stable source hashes.
- No commit/push, deployment, image publication or infrastructure change was
  performed.

## Independent verification after handoff

Codex corrected the BASIC metric filter (global sync gauges retained, named
series available in SOAK), removed per-submit Arc/String clones, and reviewed
fresh-generation capture ordering. All 13 sync HTTP integration tests passed.
The test-only port helper was corrected after two recorded final-matrix failures;
concurrent tests remain enabled. See the root review for the regression evidence
and the external-process reservation limitation.

The complete subsequent source/feature/process run exited successfully. Exact
suite counts, frozen debug artifact hashes and SDK/TLS cases are recorded in
[m3-sync-queue-verification.json](m3-sync-queue-verification.json). The source
manifest was identical before and after the checks; all 262 SDK files are unchanged.
This supersedes the implementer-only verification above. Release artifact checks
and the scoped footprint diagnostic subsequently passed, as recorded below.


## Module acceptance

The source commit `a786103` and both exact release compositions are accepted
following Codex's independent final matrix and release checks. The historical
implementer-only section above is not the final acceptance record. See
[release evidence and limits](m3-sync-queue-release-diagnostic.md). No new default
module/dependency or SDK change; M3's remaining observability/control work stays
open.
