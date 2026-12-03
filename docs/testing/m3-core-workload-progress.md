# Core generic path counters — progress

Date: 2026-12-03. Baseline Java `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Native start `bed00aa` (accepted/pushed). This increment ungates the existing six
generic path cells in the no-module core. **Correction after root review:** the
earlier candidate also exported per-function workload gauges in core; that was
rejected. `SchedulerConfiguration` is strategy-conditional and contains the only
production `WorkloadMetricsBinder`; the no-queue fallback creates none. Workload
gauges remain queue-feature-scoped. Timers, ADVANCED/profile-info and D20
timer-sum arithmetic remain pending/out of scope. No new dependency, default
module, engine, fake queue or empty core reservation map remains.

## Source mapping

- `Metrics.admitted/refused/replayed` (`Metrics.java:63-83`) emit
  `function_admitted_total`, `function_refused_total`,
  `function_replayed_total` with `function` and `path` tags.
- Direct admission (`ReactiveInvocationCoordinator.admitLocally:257-261`) counts
  `admitted` after execution/input quota and waiter reservation, **before**
  `dispatchDirect`. A later direct capacity refusal therefore counts admitted and
  not refused.
- Generic `refused` comes only from queue publication false returns
  (`InvocationEnqueueSupport:38-49`), the early queue-full advisory
  (`InvocationService:205-214`), and sync-gateway rejection. Quotas, busy 409,
  disabled 501, key-budget 429, direct capacity 429 and generic publication
  throws are not generic refused.
- Replay (`InvocationExecutionFactory.replayOf:105-131`) counts one `replayed`
  per request for Live, Settled or Gone keyed lookups; it is never an admission.
- `WorkloadMetricNames`: `function_queue_depth`, `function_inFlight`,
  `function_effective_concurrency`, `function_dispatchable_backlog`.
  `WorkloadMetricsBinder` registers all four at function registration.
  `EngineWorkloadMetricsSource` maps queue depth/backlog to engine reservations,
  inFlight/effective to the capacity authority. Effective concurrency is
  ADVANCED-only and denied in BASIC.
- Wiring correction: `SchedulerConfiguration` is
  `@ConditionalOnBean(SchedulingStrategy.class)` and contains the only production
  `WorkloadMetricsBinder` construction (`SchedulerConfiguration.java:186-188`).
  The no-queue fallback (`InvocationEnqueuerAutoConfiguration`) has no binder.
  The four workload gauges therefore do **not** exist in core; the original
  generic `Metrics` path counters do.

## Native changes

- `crates/control-plane/src/capacity.rs`: `QueueCounters`, `QueueMetric`,
  `QueueFunctionSnapshot`, `CapacityState.queue_counters`,
  `record_queue_metric`, and `queue_metric_snapshot` are now compiled in every
  build. The `Refused` variant is feature-only at construction; core marks it
  dead-code allowed because core has no queue and must not infer refused from a
  direct/quota 429.
- `crates/control-plane/src/invocation.rs`: the `record_queue_metric` wrapper is
  ungated.
- `crates/control-plane/src/api.rs`: direct sync admitted hooks in both keyed
  Fresh and unkeyed paths are ungated; sync keyed Live/Settled/Gone replay
  observation (one per request, surviving lookup retry) is ungated. Async replay
  and queue publication hooks stay feature-gated; core `:enqueue` remains 501.
- `crates/control-plane/src/management.rs`: `path_counter_metrics` runs in every
  composition and emits all six path cells per active lifecycle-owned name,
  including zero async cells. `workload_gauge_metrics` is queue-feature-only and
  preserves the accepted gauge values/names and export order (workload gauges,
  then path counters, then engine/scheduler/switch/sync families). Engine
  aggregate gauges, `scheduler_active`/switch and sync_queue families remain
  feature-gated (`engine_metrics`). No empty core reservation collection and no
  duplicate exporter. Existing nine scalar application counters are untouched.
- `crates/control-plane/tests/m3_core_workload.rs`: core-only real HTTP
  regressions.
- `crates/control-plane/src/capacity.rs`: core lifecycle unit test for the six
  cells (zero, update preserved, removal hidden, replacement zero, late no-op).

## RED evidence

Initial missing-core run before implementation:
`cargo test -p nanofaas-control-plane --test m3_core_workload --locked --offline`
exit 101, 0 passed, 6 failed. The missing-series failures included path counters and the subsequently
rejected workload-gauge expectations; only the path-counter subset establishes
required core behavior. the quota test also exposed an invalid
fixture (`executions_per_function` must be set with `executions_global: 1`),
corrected before implementation. No compilation-only RED.

Correction RED for the rejected workload gauges: after adding absence
assertions, a temporary reintroduction of the rejected core
`function_queue_depth` emission produced exit 101, 3 passed, 4 failed, all with
"`function_queue_depth` must not be exported without the queue workload binder".
The temporary probe was removed immediately; the corrected source then passed
7/7. This is recorded as the actual RED/GREEN sequence for the correction.

## Checks actually run (local, locked/offline)

- `cargo fmt --all -- --check`: exit 0.
- Clippy `cargo clippy -p nanofaas-control-plane --lib --tests -- -D warnings`:
  exit 0 for core, `async-queue`, `sync-queue`, and both.
- Library tests:
  - core: 451 passed, 0 failed, 1 ignored (452 run).
  - `async-queue`: 472 passed, 0 failed, 1 ignored (473 run).
  - `sync-queue`: 472 passed, 0 failed, 1 ignored (473 run).
  - both: 485 passed, 0 failed, 1 ignored (486 run).
- `m3_core_workload` (core): 7 passed, 0 failed. Covers six path families,
  direct sync admitted, async 501 not an admission, keyed replay once per request
  without a second admission, physical capacity ownership held through callback
  until drain, quota refusal not generic refused, retry not a second admission,
  removal/re-registration lifecycle, and absence of workload/effective/
  scheduler/sync families in both BASIC and SOAK. Physical ownership is asserted
  through the invocation snapshot, not a core gauge.
- `m3_application_counters`: core 6 passed; `async-queue` 9; `sync-queue` 10;
  both 11; 0 failed.
- `m3_queue_metrics` (`async-queue`): 10 passed, 0 failed.
- `m3_async_queue` (`async-queue`): 24 passed, 0 failed.
- `m3_sync_queue` (`sync-queue`): 13 passed, 0 failed.

## Scope and limitations

- This closes only the documented core generic path-counter availability residue.
  Timers, ADVANCED profile and profile-info, autoscaler/concurrency control,
  remaining observability, and D20 timer sums remain open and
  are not claimed.
- Core `:enqueue` remains Java 501 and contributes no async admission.
- Direct capacity/quota/disabled/key-budget 429/501/409 paths intentionally do
  not increment generic refused.
- Core has no workload binder, engine or sync module: no
  `function_queue_depth`, `function_inFlight`,
  `function_effective_concurrency`, `function_dispatchable_backlog`,
  `scheduler_*` or `sync_queue_*` family is exported. Physical capacity
  ownership is still held until transport drain and is visible in the internal
  invocation snapshot, not a public core gauge. Removed core functions lose
  their path series immediately.
- The original exporter probe proves selected counter/timer/profile behavior,
  not runtime event placement; the workload probe has explicit source/fixture
  boundaries. These finite probes do not prove full Java HTTP behavior.
- Root accepted the corrected implementation after independent child-process
  checks and the final stable-source feature/Clippy/SDK matrix. Root removed a
  temporary cloned counter-name vector; the exporter borrows the same snapshot.
  [Review](../reviews/2026-12-03-core-path-counter-root-review.md) and
  [final results](m3-core-path-counter-verification.json) distinguish this final
  acceptance from the implementer's earlier checks above.
