# Application counter integration

Status: accepted; [root review](../../reviews/2026-12-03-application-counter-root-review.md). Bounded increment after accepted sync source `a786103` and release
acceptance `4242594`. It implements part of queue-plan Tasks 4/5; it does not close
M2/M3 or timer/outcome parity. Codex owns source review and independent acceptance;
DeepSeek implements with explicit xhigh. Java baseline
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; SDKs/Java are read-only. All execution
is local, no VM or inference-host application testing.

## Deliverable

Add five application counters: `function_enqueue_total`,
`function_queue_rejected_total`, `function_dispatch_total`,
`function_retry_total`, `function_timeout_total`, each with the existing
`function` label only. Add `scheduler_switch_total{outcome}` for committed,
noop and refused outcomes. No new dependency, default module, metric history,
execution/generation labels or dynamic label cardinality.

The five application counters exist independently of queue modules in Java.
Their native lifecycle/storage and exporter must work in the core build too;
queue-specific publication events naturally exist only when that mechanism is
present. Keep the existing accepted path counters and workload/sync gauges
unchanged. Their currently queue-feature-scoped availability in a no-module core
is a separate full-core observability residue; do not silently claim it resolved
by these five additions.

Success/error/cold/warm counters and timers are the following increment. In
particular, do not add a generic success/error hook to every terminal transition:
Java `completed` and `terminal` have different meanings. The latter records only
end-to-end/completion timers; passive queue-owned termination must not acquire an
extra completed event. Full application timer/profile support remains required
by the port, even though it is outside this bounded slice.

## State and lifecycle

Extend the existing capacity-generation entry with fixed counter cells. Reuse
its lifecycle-owned registration/removal authority and locking; no second map of
registered/historical names. Eager zero-valued application series exist only for
registered functions. Idempotent registration/update preserves values; remove
hides them immediately; re-registration starts zero; late events for absent or
standalone/unowned entries are no-ops. Failed catalog changes must not install
series; accepted durable changes remain owned after caller cancellation.

Name-scoped enqueue/rejection/dispatch/timeout and generation-checked retry
observations are distinct operations. A late name-scoped event may affect the
replacement's current meters, as Java does; do not silently generation-fence it.
Retry observation must check the immutable logical generation against the current
capacity entry atomically with the increment. Observation belongs outside the
invocation monitor/engine gate; preserve all established lock and cleanup rules.
Use saturating fixed-width counters as existing native metrics do.

Scheduler outcome state is at most three fixed cells and belongs to the existing
engine/runtime lifetime. Prefer the existing switch observation boundary; keep
callbacks/destructors outside the engine gate. No outcome series before a switch
of that outcome (Java creates it lazily). A no-op still counts; a refusal leaves
active strategy and reservations unchanged. Do not add a public switching route:
that remains M5. Existing active-strategy gauge and both-direction tests stay.

## Event boundaries to verify against original call sites

- **Enqueue:** original `InvocationEnqueueSupport.publishOrThrow` counts after a
  successful publication, for both fresh work and retries. Direct first attempts
  do not enqueue. Existing admitted counters remain once per fresh invocation.
- **Queue rejection:** false publication and original early-full advisory paths;
  include retries where the source really reaches/refuses publication. Generic
  thrown arithmetic/identity errors are not queue rejections. Neither quotas,
  disabled 501, pending-key 409, key-budget 429 nor initial queued-reader 500
  automatically count. Do not infer this counter from an HTTP status alone.
- **Dispatch:** original observer `submitted` after successful attempt/input
  begin, before dispatch. Include LOCAL/EXTERNAL, direct/queued and retries.
  Stale/callback-suppressed work or failed physical input preparation does not
  dispatch. This event is distinct from the sync estimator's submit-settlement
  sample, which also samples failed submissions.
- **Retry:** original `AttemptCompletion` prepares the queued input first,
  releases the record monitor, checks generation, then notifies `retried` before
  publication. A retry decision alone is insufficient. D18 input-preparation
  failure happens before the original notification. Capture the precise native
  equivalent for queued and legacy direct retries, including profile/slot/
  generation refusal, without changing scheduling behavior to obtain a metric.
- **Timeout:** original `ReactiveInvocationCoordinator` counts each caller waiter
  whose own budget elapses (408), including live keyed replays. It does not settle
  the invocation or count backend/queue timeout errors. Disconnected callers and
  already-archived replay are not extra timeouts. Centralize the five native
  timeout-response paths without duplicating accounting or changing envelopes.

Before editing, produce a concise path-to-source event map. If source evidence
contradicts the earlier audit, preserve source behavior and document the ruling.
Ordinary decisions preserving Java semantics need no additional user approval.

## Proof and acceptance

The [original-Metrics exporter probe](../../../tools/java-oracles/application-metrics-export/README.md) executes unchanged Metrics,
MetricsProfileConfiguration and SyncQueueMetrics with actual Micrometer/
Prometheus and explicit SPI fixtures. It can prove names/types/labels, eager/lazy
registration and profile/lifecycle behavior, **not actual invocation event
placement**. Root independently replayed its 3,508 selected rows over 45 profile/phase observations and checked counter lifecycle/profile expectations. Existing source oracles likewise
do not replace native ownership/interleaving tests.

Add targeted regressions for:

1. Registered zero series, update/remove/re-register, absent-name no-op and name
   versus generation attribution, failed/cancelled durable changes.
2. Fresh publication, retry publication and refusal, early-full versus quota,
   generic overflow with no rejection increment, queued reader failures and D18.
3. Direct and queued dispatch, warm/stale suppression, callback before dispatch
   and before HTTP drain, one retry observation per prepared attempt.
4. Independent caller timeouts on one keyed execution; later success/replay
   does not add timeout/dispatch; no async caller timeout.
5. Switch committed/noop/refused lazy series, preserved active gauge and
   reservation state, best-effort observation outside the gate.
6. Real HTTP scrapes under BASIC/SOAK for core/async/sync/both; label escaping;
   source profile filters and no phantom series during removal.

Run focused tests first with real exit statuses, then hand off exact evidence,
files, source mapping and any limits. Do not commit/push as implementer. Codex
reviews final hooks/locks/ownership and runs the feature/Clippy/process matrix
appropriate to these changes, checks SDK hashes, then commits/pushes accepted
work and continues outcome counters/timers. Avoid repeated whole-workspace runs
without new changes or unresolved failures.

## Independent retry notification evidence

The [retry observer probe](../../../tools/java-oracles/retry-observer-boundaries/README.md)
now reproduces 14 rows over six scenarios using 35 unchanged source files and
five declared stand-ins. It confirms notification after successful input
preparation and before publication, generation filtering after replacement,
NO_ATTEMPT on refused/thrown publication, and callback-before-dispatch warm
completion with NOT_MEASURABLE markers. Failed preparation produces no retry
notification (the known Java D18 stuck-record issue remains intentionally fixed
in Rust). Observer exceptions do not prevent publication. The fixture store does
not wire terminal observations; concrete Metrics/wrapped-publication calls are
not executed. Keep that evidence boundary explicit.
