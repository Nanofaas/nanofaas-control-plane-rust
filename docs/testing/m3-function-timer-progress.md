# M3 function timer/profile integration — implementer progress

Status: bounded candidate complete and self-corrected after early root review.
Root has **not** accepted it; the initial print run was interrupted after early
review, then resumed on the same task. No commit/push was made.

## Source mapping

Baseline Java `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

- `Metrics.registerMeters` / `timer` / `completionTimer`: four function timers,
  six `function_completion_latency_ms{function,path,outcome}` series, one
  untagged `scheduler_switch_duration`.
- `ExecutionCompletionHandler.completed`: active attempt timers/cold-warm only
  for a real attempt; individual `NOT_MEASURABLE` values are skipped.
- `ExecutionCompletionHandler.terminal`: every terminal settlement records e2e
  and the path/outcome completion series.
- `AttemptCompletion.publishFinalCompletion` and
  `OutOfBandConclusions.recordTerminalConclusionOnce`: whole-millisecond e2e
  and final-attempt service/queue values, then back to nanoseconds; retry
  exhaustion is `NO_ATTEMPT`.
- `ExecutionRecord`: first attempt enqueue = admission; retry resets enqueue and
  clears start; latency/queue wait use the final attempt only.
- `Metrics.completion`: success; else timeout only for `TIMEOUT`/`*_TIMEOUT`;
  else error.
- Micrometer 1.18 `TimeWindowMax`: three wall-clock slots, 60-second period
  (Prometheus step), construction phase, rollback/full-clear behavior.
- `FixedBoundaryHistogram` / `PrometheusHistogram`: 68 source-derived finite
  labels `0.001`…`30.0`, cumulative buckets, `+Inf = count`.

## Event coverage

| Native settlement | Active attempt timers | E2E + completion |
|---|---|---|
| normal `conclude_attempt` terminal | final attempt: service, queue wait, cold init | yes |
| retry exhausted / D18 | none (`NO_ATTEMPT`) | yes |
| `refuse_retry` / `conclude_retry_refusal` | none | yes |
| `retire_function` retry retirement | none | yes, even with no waiter |
| `sweep_at` administrative expiry | none | yes, even with no waiter |
| `conclude_queued_terminal` expiry/removal/rejection | none | yes |
| archive budget discard | per path | yes (terminal hook still runs) |
| caller timeout / replay / archive expiry / shutdown / admission cleanup | n/a | no |

Exactly-once remains the existing completion/removal authority; no metrics-only
lifetime flag was added. Retry preparation resets attempt enqueue/start, so only
the final attempt is sampled. Callback-before-dispatch and input refusal skip
service/queue; callback-before-drain samples at the callback instant.

## Corrections applied after early root review

1. **Detached coherent snapshots.** Each generation owns one
   `Arc<Mutex<FunctionTimers>>`. Snapshotting locks only that function's timer
   mutex, copies count/sum/max and all bucket arrays, then releases. A later
   record cannot mutate an earlier snapshot, so finite cumulative buckets cannot
   exceed frozen `+Inf=count`. Histogram copies happen outside the global
   capacity mutex; rendering happens outside capacity/engine/invocation locks.
   The scheduler switch timer uses its own short observation mutex and a
   detached snapshot.
2. **Metadata once per family.** `timer_metrics` emits HELP/TYPE once per
   family (and one `_max` TYPE), then series per function/label set. Completion
   has one histogram TYPE, not one per tag set. Bucket lines are written without
   temporary label vectors.
3. **Simplified storage.** `FunctionTimers` keeps latency/e2e inline plus one
   optional `Box<DetailedTimers>` holding init, queue wait and six completion
   states. BASIC allocates no denied timers or histograms. Plain bucket arrays
   under the per-function mutex replace ten per-histogram Arcs/atomics.

## Measured state sizes (local x86_64, `size_of`; not RSS)

- `FunctionTimers` (BASIC inline) = **176 B** (was 368 B before correction).
- `DetailedTimers` heap box = **640 B**.
- `TimerState` = **80 B**; one 68×`u64` bucket array = **544 B**.
- Detailed heap buckets: latency + e2e + init + queue wait + six completion =
  10 × 544 = **5,440 B**, plus the 640 B detailed box.
- `FunctionTimerSnapshot` (detached copy) = **496 B** per function plus owned
  bucket copies (up to 5,440 B) while that one function is rendered.
- Excludes allocator overhead, `Arc`/`Mutex`/`Box` headers. One timer owner per
  generation; no history map or per-execution metrics flag.

## Checks actually run

Environment: `.local/toolchain-env.sh` equivalents, locked/offline Cargo,
`CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`,
`CARGO_INCREMENTAL=0`.

- Library tests (all passing): core 477, async 498, sync 498, both 511
  (1 ignored in each). Includes new primitive oracle tests (negative/zero,
  68 labels, cumulative buckets, staged max expiry, nonzero construction phase,
  rollback, D20 positive u128 overflow, detached snapshot, measured sizes) and
  capacity/event-placement tests.
- New real local HTTP timer suite `tests/m3_function_timers.rs`: core 4 pass;
  both-feature 6 pass. Covers BASIC summary-only/profile gauge, ADVANCED/SOAK
  histograms + six completion series + exact min/max labels, metadata-once with
  two functions, callback-before-dispatch `NOT_MEASURABLE`, final-attempt-only
  retry latency, and passive queue expiry.
- Existing regression suites: `cold_start_archive`, `cold_start_metadata_review`,
  `m3_application_counters`, `m3_core_workload`, `configuration_inputs_review`,
  `observability`, `m3_async_queue`, `m3_queue_metrics`, `m3_sync_queue` pass.
- Root checker `.local/check_function_timers_root.py` (not edited): all
  prospective cases pass — core 20, async 22, sync 23, both 23. Includes profile
  zero/bucket metadata, raw init wire cases, D20 two-sample sum
  `9223372036.855776`, held callback/replay, categories, retries, passive queue,
  replacement fencing, archive discard and two-function metadata.
- `cargo clippy --all-targets -- -D warnings`: clean for core, async, sync and
  both. `cargo fmt --all -- --check`: clean.

## Limits / pending root review

- Root acceptance and its final four-composition matrix are pending.
- ADVANCED restores the existing detailed workload/effective-concurrency and
  named sync families as well as histograms. Metrics for not-yet-integrated
  controller/runtime-config modules remain part of those later increments.
  SOAK-only ownership diagnostics remain SOAK-only, as in the source.
- Timer owner construction/phase is at generation install. This matches eager
  source lifecycle registration: ServiceDefaultsConfiguration calls
  Metrics.registerFunction, which calls metersOrNull/registerMeters. The
  construction-phase/max algorithm follows the published wall-clock oracle.
- No governor task, new dependency/default module, SDK/Java change, or new
  configuration key. Core workload gauges remain absent without queues.
- The scheduler timer exists only where the engine exists (queue builds); core
  has no switch family.

## Root acceptance

Accepted after [independent review](../reviews/2026-12-03-function-timer-root-review.md) and [final verification](m3-function-timer-verification.json). Root added immediate retirement cleanup for timer owners and exact administrative-expiry/ownership regressions. Historical implementer counts above precede those additions. Release footprint is a separate checkpoint.

The [release checkpoint](m3-function-timer-release-diagnostic.md) is also accepted: core 7.17 MiB, both queues 7.57 MiB, three fresh processes per metric profile with 64 inert functions. This does not certify invocation-load or complete-port memory.
