# M3 queue and scheduler design

Date: 2026-12-02. Status: **root-reviewed draft with corrections applied**, not an
implementation or acceptance claim. Accepted Rust entry gate: `6407e4a`; source-inspection baseline:
`7358420dd4942ec3f3ff0dbdd7d26de1f5957055`. Java baseline:
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205` (`git show <pinnedcommit>:<path>` is the
authority; unrelated working-tree changes under `docs/performance/` were ignored).

M2 remains open. This design does not close M2, does not edit M2 production/tests/docs,
does not edit the contract manifest, the SDKs or the Java checkout, and does not claim a
footprint or aggregate-heap result. The queue/provider/module work is authorized; the
open M2 items are listed in the plan as dependencies, not silently treated as done.

The isolated index foundation is now accepted; see [M3-1 evidence](../../testing/m3-index-progress.md).
Private capacity, pending store, engine, worker and hot-switch foundations are also
accepted. Production integration and routes remain planned work; see the current plan.

## Scope

This is an **M3 queue/scheduler subplan**, not whole-M3 completion. The original M3 still
includes `autoscaler` and `concurrency-control` as subsequent M3 increments. This subplan
does not silently move them to M5 or leave them unassigned; it only exposes the seams those
increments need.

In scope for this subplan:

- `async-queue`: per-function scheduling strategy and `:enqueue` capability.
- `sync-queue`: shared-queue scheduling strategy, sync admission/backpressure and
  queue-wait expiry.
- One shared scheduler engine, pending-work store, capacity/generation authority and
  switch control, composed once regardless of how many queue strategies are compiled.
- Feature/module composition for the queue features: route behavior, OpenAPI,
  configuration recognition and absent-feature diagnostics.
- Metric parity for the queue behavior covered by this subplan, using the existing native
  metrics exposition. No new dependency is required or introduced.

Sequencing decisions (not final scope reduction):

- The engine switch **API** is implemented in this subplan; the HTTP runtime-config
  scheduler endpoint belongs to M5.
- Startup `sync-queue.*` configuration is implemented in this subplan; hot `PATCH` via
  `runtime-config` belongs to M5.
- The pinned Java async/sync `openapi.yaml` overlays are authoritative for the fragments.
- No new public runtime-config stub is introduced.

Out of scope for this subplan:

- Deployment providers and managed replicas (M4).
- The `runtime-config` module and its non-scheduler namespaces (M5); the HTTP scheduler
  switch endpoint is sequenced there.
- Full CLI module surface (M5), full OpenAPI consolidation (M6), aggregate byte budgets
  and final footprint certification (remaining M2/M6).
- Full `autoscaler` and `concurrency-control` implementations; they remain subsequent M3
  increments, not M5 work.

## What the Java source actually does

The source contracts below were read at the pinned commit. They are the authority for the
port; they are not inferred from generic queue intuition.

### One engine, strategy factories, pure indexes

`SchedulerConfiguration` composes **one** `SchedulerEngine`, one `SchedulerControl` and one
lifecycle around every `SchedulingStrategy` bean. A queue module contributes only a
strategy factory (`AsyncQueueConfiguration` registers `PerFunctionSchedulingStrategy`;
`SyncQueueConfiguration` registers `SharedQueueSchedulingStrategy`). No module owns a
worker, a store or a second engine.

`SchedulingIndex` is a passive, thread-free structure confined to the engine's gate. Its
`select` is a **pure scan**: it returns the first runnable ticket and mutates nothing. It
does not remove the selected ticket and does not rotate ordering. `defer` is
order-preserving and a no-op in both built-in indexes; `advanceScanWindow` is also a no-op
for these full-head scans; `remove` is idempotent; `add` refuses a duplicate id before
mutating anything; `clear` resets identity bookkeeping.

`SchedulingTicket` carries identity, generation, admission sequence, `enqueuedAt`,
`notBefore` and an optional `queueDeadline`; it carries no payload. `PendingEntry` pairs the
ticket with the `InvocationTask` the engine dispatches.

### Per-function strategy

`PerFunctionSchedulingStrategy` groups tickets by function **name** (`generation.functionName`),
keeps one FIFO per name, an `activeOrder` deque of names holding work, and a turn cursor. A
function takes at most `DEFAULT_MAX_BATCH_PER_FUNCTION = 2` consecutive tickets before the
turn moves on. The turn advances in `remove`, not in `select` (selection must stay pure).
Any successful `remove` counts a per-function turn, including a middle removal. A blocked
function is skipped by the scan but is not removed from `activeOrder`; it becomes selectable
again when the engine's runnable predicate accepts it.

Out-of-band removal perturbs the turn: removing a ticket of a different function while
another function is mid-turn resets the turn cursor, so the mid-turn function can dispatch
one extra consecutive ticket. This is accepted source behavior, measured by
`SchedulerSwitchRaceTest.crossFunctionTurnPerturbation_*`; the port must not "fix" it
without a recorded decision. Adding `withdraw()` to `SchedulingIndex` is explicitly not
required unless fairness tests prove it material.

At the index level a **future head blocks later ready work in the same group**: the
per-function scan examines only each name's head, so a not-yet-due head hides a ready ticket
behind it under the same name. The engine separately keeps delayed tickets out of the ready
index (it holds them in its delayed set and promotes them when due); that engine behavior is
not an index property and must be stated separately in engine tests. The same distinction
applies to the shared index below.

### Shared-queue strategy

`SharedQueueSchedulingStrategy` groups tickets by **generation**, keeps one FIFO per
generation plus each generation's head ticket in a `TreeSet` ordered by
`(sequence, executionId, attempt)`. A scan walks the heads oldest first and returns the first
ticket that is due and whose generation is runnable. A blocked head never hides ready work
from another generation, however deep the queue is; a future head does block later ready
tickets in the **same generation** because only the generation head is in the head set. The
runnable predicate is evaluated at most once per generation per scan. Selection never
mutates; neither `defer` nor `advanceScanWindow` reorders anything. This replaced a rotating
64-entry window that pushed oldest tickets behind newer ones under saturation; the port must
preserve the head-index behavior, not reintroduce a rotating window.

The shared head order's execution-id component must match Java `String.compareTo`, which
compares UTF-16 code units, not Rust `String`'s UTF-8 byte order. Generated UUID execution ids
are ASCII today, but if an internal constructor accepts arbitrary nonblank ids, use
`encode_utf16()` comparison or explicitly justify a narrower reachable contract; do not add a
custom Unicode framework.

The root-executed oracle (`tools/java-oracles/SchedulingIndexProbe.java`,
`scheduling-index-results.tsv`, `scheduling-index-provenance.json`) covers 18 real cases
against the pinned seven Java classes. A second root review oracle
(`SchedulingIndexReviewProbe.java`, `scheduling-index-review-results.tsv`) covers 8 further
cases: UTF-16 tie order (per-function active order vs shared head order), attempt tie order,
queue-deadline ownership by the engine, and future-head predicate skipping. The port must
preserve all 26 results, including the new-generation-same-name case, and add source-
conformance edge cases (duplicate atomicity, Java `isBlank` validation, per-generation
predicate once, deep blocked heads, UTF-16 order). The oracles are index-only: they are not
engine or HTTP proof.

### Engine pass, reservations and wake sequence

`SchedulerEngine` is the single scheduling loop:

- One bounded pass reaps at most 64 due queue deadlines, promotes at most 64 delayed
  tickets, then makes at most one selection and carries it to a decision.
- A selection is claimed in `PendingWorkStore`; the capacity lease is acquired **outside**
  the engine gate; on success the claim is committed, the ticket is removed from the index,
  the task is submitted, and `finishSubmit` releases the reservation.
- A failed lease acquisition aborts the claim, keeps the reservation, defers the ticket
  order-preservingly, and blocks that generation until the next wake.
- A throwing lifecycle callout yields the next selection to other runnable work; it is not
  a capacity block and must not pin the head of an order-preserving index.
- The gate is a leaf: no lifecycle, provider, record or capacity-entry lock is taken while
  holding it. The one permitted outward edge is gate -> capacity-entry read.
- The worker parks on its own monitor with a 500 ms empty-queue bound and a 50 ms
  capacity-blocked bound. `signal()` clears blocked generations and advances the wake
  sequence; a park timeout re-examines capacity from scratch.
- `remove` withdraws pending/claimed work and reports it through
  `EngineDispatch.removed`; a submitting ticket is left to the lifecycle. `removeAllFor`
  drains one function under the gate; `removeExecution` removes all tickets retained for an
  execution (including a retry published while a prior attempt was submitting); `dispose`
  permanently releases retained work.
- `markDraining`/`clearDraining` and drain listeners fire once per function when its
  reservations reach zero; re-registration clears a pending drain.

`PendingWorkStore` is the reservation authority:

- A ticket occupies one reservation slot from `offer` until `finishSubmit` or `remove`.
- `claim` does not free the slot; `commit` moves claimed -> submitting and still does not
  free it; only `finishSubmit`/`remove` release it.
- `offer` is bounded by `maxPending`; `enqueue(entry, perFunctionCap)` is bounded by
  `reservedCount(function) < perFunctionCap` (including older generations).
- `snapshotPending` excludes claimed/submitting and orders by ticket sequence.
- `pendingCount` is an unprotected estimate for sync admission; the binding cap is
  `offer` under the gate. Do not promote the estimate into an authority.
- Removing a submitting ticket returns null and leaves cancellation to the lifecycle.

### Capacity and generation authority

`FunctionCapacityRegistry` is the core-owned capacity authority:

- Registration mints a process-wide monotonic `FunctionGeneration` (`functionName`, id).
  Removing a function retires the active generation; in-flight leases keep draining under
  the retired generation. Re-registering the same name mints a new generation.
- `FunctionCapacityState` uses the shared `GenerationLifecycle` protocol
  (`ACTIVE -> RETIRING -> CLOSED`). Only ACTIVE admits new work. A generation closes when
  its last retained slot is released; the closing transition is reported exactly once.
- A `DispatchLease` carries its generation, releases idempotently, and releases exactly the
  slot that attempt acquired. A late release of an old generation cannot touch a replacement.
- `tryAcquireLease` checks the generation under the function entry lock; `state()` and
  `activeGeneration()` are **snapshot reads**. If implemented with `RwLock`, that is not a
  lock-free design: the read still takes a read lock and must be reviewed for lock ordering
  and for any lock held across an `await`. The current Rust invocation path already consults
  the registry; a future capacity task must not introduce a new lock cycle or an outward
  lock edge from the engine gate without proof. Review the capacity locking task separately
  before implementing it.
- Capacity listeners fire after the entry lock is released, when a function transitions to
  having a free slot (raised effective/configured concurrency, lifted pause, direct lease
  release). The engine registers one listener that calls `signal()`.
- The effective concurrency is clamped to the configured concurrency; the governor can only
  throttle below the registered ceiling.

### Admission profiles and route behavior

`SchedulerConfiguration` resolves an immutable `AdmissionProfile` at startup:

- Explicit `nanofaas.admission.profile` wins (trim, upper-case, `-` -> `_`).
- Otherwise: `FUNCTION_QUEUE` if `per-function` is compiled; else `SYNC_QUEUE` if
  `shared-queue` is compiled; else `DIRECT`.
- `nanofaas.invocation.async-enabled` defaults to `profile == FUNCTION_QUEUE`; an explicit
  boolean overrides it. The resolved `asyncEnabled` is the `supportsAsync()` capability: it
  can therefore be explicitly `true` even in a sync-only profile, where async admission then
  delegates to the sync gateway. It is not tied to the compiled async module alone.
- Profile, selection strategy and invocation kind are independent axes. Do not derive one
  from another beyond the source's explicit default rules.
- Initial strategy: explicit `nanofaas.scheduler.strategy`; else `per-function` if present;
  else the first available id. An unknown explicit id fails startup (`StrategyRegistry`).

The source reads these two keys through `Environment.getProperty`, not a
`@ConfigurationProperties` record. The real Boot environment probe confirms both
`NANOFAAS_INVOCATION_ASYNCENABLED` and `NANOFAAS_INVOCATION_ASYNC_ENABLED` resolve, and the
canonical no-hyphen spelling wins when both are present. Future config tests must record
that precedence. `NANOFAAS_ADMISSION_PROFILE` resolves to `sync-queue`.

Without any scheduler/queue bean, `InvocationEnqueuerAutoConfiguration` supplies
`InvocationEnqueuer.noOp()` for admission and a **separate** bounded retry provider; it does
not resolve an admission profile from the environment. Do not assume profile keys are read
in the `DIRECT` fallback path.

`InvocationEnqueuer` semantics:

- `FUNCTION_QUEUE`: initial admissions go straight into the engine; retries use the same
  engine; `isQueueFull` is advisory and authoritative admission is `engine.enqueue`.
- `SYNC_QUEUE`: fresh sync admissions go through `EngineSyncQueueGateway`; retries and
  async admissions (when explicitly enabled) delegate to the same gateway.
- `DIRECT`: no queue module resolved; refuses queue admission and uses direct dispatch.

`ReactiveInvocationCoordinator.admitLocally` decides the sync path:

1. If `SyncQueueGateway.enabled()` (profile `SYNC_QUEUE` **and** `sync-queue.enabled`),
   prepare the queued task and call `enqueueOrThrow`; a `SyncQueueRejectedException`
   becomes a 429.
2. Else if `InvocationEnqueuer.queueStrategy() == FUNCTION_QUEUE`, enqueue into the
   per-function engine (this is the path with both queue modules and the default profile).
3. Else dispatch directly with the core capacity lease; no room is `QueueFullException`
   (429), never an unbounded queue.

`EngineSyncQueueGateway`:

- `enabled()` is gated on the resolved `SYNC_QUEUE` profile, not on `sync-queue.enabled`
  alone; this closes the known mis-route where both modules were compiled but the profile
  was `FUNCTION_QUEUE`.
- Admission computes `deadline = now + max-queue-wait`; a retry whose `notBefore` is at or
  after that deadline is refused with `TIMEOUT` (expiry wins at equality), so the execution
  concludes with the function's own answer instead of a hidden queue timeout.
- Depth uses `PendingWorkStore.pendingCount()` as an estimate; the binding cap is the
  store's `maxPending` (= `sync-queue.max-depth` in the `SYNC_QUEUE` profile).
- Ticket `queueDeadline` is set; function cap is `max(1, spec.queueSize)`.

`SyncQueueAdmissionController` rejects `DEPTH` when `depth >= maxDepth`, and `EST_WAIT` when
admission is enabled and the estimated wait exceeds `maxEstimatedWait` (sub-second precision;
a zero max wait rejects). `WaitEstimator` uses a 30-bucket ring per function plus one global
ring, per-function fallback to global below `perFunctionMinSamples`, a bounded state table
(8192), and idle-state maintenance. It never rejects a request the exact computation would
admit; it errs toward admitting by at most one bucket or by using the global throughput.

### Async HTTP response

`InvocationController.invokeAsync`:

- `functionService.get` missing -> 404; `enqueuer.supportsAsync()` false ->
  `AsyncQueueUnavailableException` -> 501 empty body.
- A keyed replay can return a terminal response; a live keyed replay returns
  `{executionId, status:"queued"}`; an evicted outcome returns 410 with
  `X-Execution-Id`; a busy key returns 409; quota/key budget returns 429.
- The controller wraps **all normal admission/replay responses** in **202 Accepted**, not
  200, including a terminal envelope whose payload carries status 500 or 404. The source
  `ResponseEntity.accepted` construction has no explicit `X-Execution-Id` header; do not
  blindly reuse the sync `invoke_response` status/marker/header builder.
- Exceptions keep their distinct statuses: 404 missing, 501 unsupported, 429 quota/queue,
  410 gone, 409 busy.
- `:enqueue` ignores `X-Timeout-Ms`; the typed timeout binding belongs to `:invoke` only.

### ASYNC retention

Java `ExecutionRecord.readableAfterFinishing` is `task.kind() == ASYNC || keyed`. Current
Rust `publish_terminal` chooses the full readable archive only when
`idempotency_key.is_some()`, so it is insufficient for an unkeyed ASYNC execution. Adding
enqueue must carry the original invocation kind/readable flag and retain the **full** result
for an unkeyed ASYNC execution with the long readable TTL (`properties.ttl` for readable,
else `syncTtl`), not the compact keyless SYNC archive. Tests must cover a delayed poll of an
unkeyed ASYNC execution, expiry at the correct TTL, and the terminal status GET contents.

A fresh/live async response uses the existing seven-field `InvocationResponse` model:
`executionId`, `status:"queued"`, and null `output`, `error`, `statusCode`, `headers`,
`encoding`. The two-field OpenAPI summary does not override actual record serialization.

### Ownership order

`ExecutionInputResources`, `RetainedInputLease`, `QueuedInputLease` and `PhysicalInput`:

- The canonical base owner starts at one reference. `RetainedInputLease.retain()` fails at
  `references >= maxReferences` and refuses readers after the base has settled.
- `prepareForQueue` retains a queued-input reference under the execution-record monitor
  before the task is published to any queue.
- `AttemptCoordinator.dispatchInternal`, under the record monitor:
  1. checks terminal/stale;
  2. opens the physical input reader (`openPhysicalInput`) **before** releasing the queued
     reference;
  3. releases the queued reference (`task.releaseQueuedInput()`);
  4. marks the transport as owning capacity and marks the execution RUNNING.
  A failure in step 2 is `failInputPreparation`: close any physical reader, release the
  attempt lease, release the queued input, and complete warm with
  `INPUT_CAPACITY_EXHAUSTED`.
- `AttemptCompletion.prepareRetry` resets the record and calls `prepareForQueue` under the
  monitor, so the next attempt already holds its queued reference when it becomes visible.
  Publication happens outside the monitor. A refused publication releases the queued input
  and concludes with the triggering failed answer (no invented capacity error).
- The dispatch lease and physical input are released only when the **raw transport drains**
  (`AttemptHandle.drained`), not when the logical outcome completes. A callback can select
  the terminal answer while the transport still holds capacity.
- Logical settlement releases the logical execution reservation and the canonical base
  owner together. Physical readers keep the input charged until they drain. The input-byte
  reservation is released only when the last physical owner drops.

### Queue lifecycle events

`ExecutionStore.expired/removed/rejected` call `concludeQueued`:

1. `task.releaseQueuedInput()` first;
2. mark `QUEUE_TIMEOUT` (expiry), `FUNCTION_REMOVED`, or `DISPATCH_REJECTED`;
3. settle through the one lifecycle, which protects the key, publishes the answer,
   archives, releases logical resources and notifies observers exactly once.

Terminal settlement notifies `QueueLifecycle.onExecutionGone`, which
`SchedulerConfiguration` wires to `SchedulerEngine.removeExecution(executionId)`. This is
what removes a pending retry ticket after a callback or expiry settled the execution, and
what releases its queued input reference.

### Waiter behavior

A sync waiter's own timeout/disconnect ends only that waiter (`408`/dropped receiver). It
does not cancel the shared execution, its retry, its queue ticket or its capacity lease.
The shared execution keeps running and its real result remains available to a later poll or
keyed replay. This is already implemented in Rust and must remain true in queue mode.

### Delete/recreate and shutdown

- Function removal retires capacity **before** draining pending tickets; an admission
  ordered before the drain is drained, one ordered after is refused. Re-registration mints a
  new generation; an old lease can only release its own retired generation.
- `removeAllFor` removes pending/claimed tickets of the function and reports them as
  `FUNCTION_REMOVED`; submitting tickets belong to the lifecycle and are left alone.
- Shutdown stops admission, drains/aborts owned work, releases logical and physical
  ownership, clears outcomes/idempotency and stops the worker. Physical input is not dropped
  before the transport is actually aborted/drained.
- Administrative expiry cancels the current transport handle and concludes
  `EXECUTION_EXPIRED`; the physical lease/input release follows the real drain.

### Module composition and OpenAPI

- `async-queue` and `sync-queue` have `defaultEnabled=true` in the pinned descriptors, but
  Rust `default = []` remains the edge decision. `java-default` selects the Java default set;
  `core` selects none.
- `autoscaler` and `concurrency-control` require one of the two queue modules
  (`requires.oneOf`); they are not enabled implicitly.
- The async fragment removes the `:enqueue` 501 response, adds 202 with
  `EnqueueResponse {executionId, status:"queued"}`, and adds 429/500. The sync fragment adds
  `Retry-After` and `X-Queue-Reject-Reason` headers to the sync 429. Rust must compose these
  fragments only when the corresponding feature is compiled; absent features keep the
  explicit 501/absent diagnostics.
- No module may be silently activated by Cargo feature unification. `build.rs` validates the
  exact feature selection and refuses unimplemented modules.

## Current Rust baseline and the gap this design closes

At accepted entry gate `6407e4a` (source-inspection baseline `7358420`):

- `crates/control-plane` has only the `build-metadata` optional feature; `default = []`.
- `:enqueue` is an unconditional empty 501 (`api.rs`, `enqueue`).
- Invocations use the direct per-execution coordinator (`InvocationShared::spawn_execution`,
  `run_execution`): the first concurrency slot is acquired at admission, retries wait in the
  coordinator, and no queue ticket exists.
- Canonical input ownership is `InputReferences` + `ExecutionOwnership`; `begin_attempt`
  takes the physical reader under the invocation lock. There is **no queued-input
  reference**, which is the documented `max-input-references` gap for retries.
- `Registry` mints a per-function `generation: u64`; there is no active/retiring/closed
  capacity generation authority with leases.
- `retry_max_outstanding` (264) bounds direct retry jobs; there is no queue store, queue
  deadline, sync admission, WaitEstimator, strategy index or switch control.
- `startup_input` diagnoses `nanofaas.scheduler.strategy` and all `sync-queue.*` keys as
  unsupported. `nanofaas.admission.profile` and `nanofaas.invocation.async-enabled` are not
  in the recognized inventory and would be rejected by the unknown `NANOFAAS_*` guard.

## Proposed native Rust architecture

### Feature and module layout

Approved design constraints: internal modules with Cargo features and optional dependencies;
no one-crate-per-module; no duplicated engines; no speculative plugin framework; no default
optional modules. The proposal is:

| Selection | Cargo features | Strategies compiled | Default profile | `:enqueue` | Sync `:invoke` path |
|---|---|---|---|---|---|
| core | none | none | `DIRECT` | 501 (unconditional: no queue enqueuer) | direct dispatch |
| async only | `async-queue` | `per-function` | `FUNCTION_QUEUE` | **default** 202 (async-enabled defaults true); explicit async-enabled=false -> 501 | function queue |
| sync only | `sync-queue` | `shared-queue` | `SYNC_QUEUE` | **default** 501 (async-enabled defaults false); explicit async-enabled=true -> 202 through the sync gateway | sync admission if enabled, else direct |
| both | `async-queue`, `sync-queue` | both | `FUNCTION_QUEUE` | **default** 202; explicit async-enabled=false -> 501; explicit sync-queue profile changes the default to 501 unless async-enabled=true | function queue unless explicit `sync-queue` profile |
| autoscaler/concurrency | queue feature + subsequent M3 module feature | one queue required | as selected | as selected | as selected |

The 501 entries above are defaults, not unconditional feature guarantees: `supportsAsync()`
returns the resolved `asyncEnabled` flag, so an explicit `nanofaas.invocation.async-enabled=true`
can enable `:enqueue` in a sync-only profile (delegating to the sync gateway). Only the core
selection has no queue enqueuer and therefore no async capability.

No public `queue-core` feature is introduced. The shared scheduler/capacity modules are
compiled with `#[cfg(any(feature = "async-queue", feature = "sync-queue"))]`; the direct
coordinator remains the core path when neither is compiled. `build-metadata` is unchanged.

### Proposed module map

| File (new or changed) | Responsibility |
|---|---|
| `src/scheduler.rs` (new; first as private `#[cfg(test)]` foundation, later queue features) | `TicketId`, `FunctionGeneration`, `SchedulingTicket`, `PendingEntry`/`InvocationTask`, `PendingWorkStore`, `SchedulingIndex`, per-function and shared-queue indexes, `StrategyRegistry`, `SchedulerEngine`, `SchedulerControl`/snapshot/switch error, `EngineDispatch`/`EngineReadiness`, queue snapshot |
| `src/capacity.rs` (new, queue features) | native generation authority, per-generation state/lifecycle, dispatch leases, capacity listener/wake, effective concurrency |
| `src/queue.rs` (new, queue features) | admission profile, engine-backed enqueuer, sync gateway, sync admission controller, `WaitEstimator`, sync config snapshot, reject reason/error |
| `src/invocation.rs` (changed) | queued admission/live-record fields, queued input lease, physical-open-before-queued-release, queue retry preparation/publication, terminal -> engine removal; direct path preserved |
| `src/state.rs`, `src/server.rs` (changed) | optional engine handle, scheduler start/stop/shutdown, capacity registration hooks, execution-gone hook |
| `src/registry.rs` (changed) | `DispatchSpec.queue_size`; capacity generation registration/retirement on register/update/remove |
| `src/config.rs` (changed) | feature-gated queue config fields, profile/async/strategy/sync-queue validation |
| `src/startup_input.rs` (changed) | recognize queue keys only when their feature is compiled; absent-feature diagnostics remain fail-closed |
| `src/api.rs` (changed) | feature-gated `:enqueue` 202/501, sync queue 429 headers, keyed async replay/409/410/429, optional switch route decision |
| `src/openapi.rs`, `build.rs`, `src/openapi/*.json` | compose async/sync fragments; keep core 501 when absent |
| `Cargo.toml` | `async-queue`, `sync-queue` features; no new runtime dependency |
| `tests/*.rs` (new M3 tests) | index policy, engine/store, capacity/generation, async route/feature matrix, sync admission/switch, queue ownership |

No new crate, no allocator, no router generator, no framework. Tokio (`Notify`, `Mutex`,
`JoinSet`/`JoinHandle`, `time`) and standard collections (`HashMap`, `VecDeque`, `BTreeSet`)
are sufficient. The engine is a Tokio task with a `Mutex<EngineState>` gate and a `Notify`
wake; capacity reads under the gate use an `RwLock` snapshot read, capacity mutation and
listener wake happen outside the gate.

### Engine shape

- `PendingWorkStore` mirrors the Java reservation lifecycle: `offer`, `claim`, `abort`,
  `commit`, `finishSubmit`, `remove` (refuses submitting), `reservedCount`,
  `snapshotPending` (ordered by sequence, excludes claimed/submitting), `pendingCount`
  (advisory estimate), `claimedCount`, `submittingCount`.
- The engine state holds the active `(strategy_id, index, epoch)`, the deadline set, the
  delayed set, blocked generations, `yielding_after_throw`, per-execution ticket sets,
  queue caps and draining names. A pass reaps at most 64 deadlines, promotes at most 64
  delayed tickets, selects one ticket, claims it, acquires the lease outside the gate,
  commits/submits, and finishes the submit. The worker parks on `Notify` with the same 500 ms
  / 50 ms safety bounds.
- `switchTo` validates the target before the gate, rebuilds the candidate under the gate from
  pending entries in sequence order, refuses above 10,000 tickets or a 50 ms budget
  (`TEMPORARY_CAP`/`TIMEOUT`), commits by publishing the new active pair with `epoch + 1`,
  and clears the superseded index. A provisional claim carries the epoch and is returned to
  whichever index is active when it lands. A failed switch leaves the previous strategy and
  every reservation untouched.
- `SchedulerControl::snapshot` returns the active id and available ids; unknown ids fail
  startup or are refused by `switchTo`.
- The engine exposes an execution-gone hook; terminal settlement calls
  `remove_execution(execution_id)` outside the record lock so pending retry tickets and their
  queued references are released.

### Capacity shape

- One internal `FunctionGeneration { function: String, id: u64 }` value is defined once and
  reused by both the scheduler/index foundation and the later capacity task. Do not define a
  second generation value in Tasks 1 and 2. It uses the registry generation as the id (one
  registry per process). `CapacityRegistry` stores per-function entries with an active
  state and draining states. `register` mints/reuses a state; `remove` retires; `state` and
  `active_generation` are snapshot reads (not lock-free if backed by `RwLock`);
  `try_acquire` returns an idempotent lease bound to the generation; `release` decrements
  that generation only.
- `GenerationLifecycle` mirrors ACTIVE/RETIRING/CLOSED and the exactly-once close transition.
- `set_effective_concurrency` clamps to configured; a capacity opening wakes the engine via
  a registered listener after the entry lock is released.
- The registry's `generation` remains the public fence for callbacks/retries; the capacity
  generation value carries the same id plus the function name.

### Admission and ownership sequence

The critical order is fixed by the source and must be reproduced exactly:

```
admission:
  acquire/reserve key claim (if keyed)                 (claimed, not yet published)
  reserve logical execution + canonical input bytes   (base reference = 1)
  insert live record; retain queued input reference    (references = 2)
  admissionAction.run(): engine.enqueue(ticket)        (outside record monitor)
  if refused: abandon admission; release queued reference;
              rollback record/resources; abandon/reclaim key claim; 429
  lookup.publishAdmission()                            (only after admission succeeded)
```

The key claim is **reserved/prepared** before admission, but **published** only after
`admissionAction.run()` succeeds. `InvocationEnqueueSupport.admitIfNew` runs the admission
action first and then `lookup.publishAdmission()`; a failure calls `abandonAdmission()`,
which removes the record, rolls back resources, and abandons the claim (or marks it
reclaimable if it was already published). Do not describe the pre-admission reservation as
a published claim. Atomic publication in the Rust pending store remains an integration
review point for Task 3, not an index concern.

dispatch (engine worker):
  select -> claim -> capacity.try_acquire(generation)  (outside engine gate)
  commit; remove ticket from index
  submit(task) outside engine gate:
    record monitor:
      terminal/stale? -> release capacity lease, release queued reference, return
      physical = input_references.retain()              (references = 3)
      drop(queued_reference)                            (references = 2)
      mark running
    spawn attempt holding physical guard + capacity lease + Arc<ExecutionOwnership>
  finishSubmit

attempt completion:
  record monitor:
    stale/terminal -> ignore
    retryable, generation current, due before lifetime, retry slot available:
      attempt += 1; retain queued reference; prepare next task; retry_due = due
    else:
      completed = true; publish terminal (release base, archive, wake waiters)
  outside monitor:
    retry prepared -> engine.enqueue(next ticket) with notBefore
      refusal -> release queued reference; conclude terminal with the triggering answer
    terminal -> engine.remove_execution(execution_id)
```

`publish_terminal` is the single terminal step: key tombstone, logical release, canonical
base release, outcome archive, waiter wake. It is idempotent. The physical reader and
capacity lease are released only when the attempt future is dropped after real drain.

Queue removal/expiry path:

```
engine expired/removed(task):
  task.release_queued_input() first
  if record still expects this attempt and is not terminal:
    mark QUEUE_TIMEOUT / FUNCTION_REMOVED / DISPATCH_REJECTED
    settle once (key, answer, archive, logical release, observers)
```

### Native ownership integration review gate

A queued task must retain canonical payload ownership and `Arc<ExecutionOwnership>`,
not just `InputReferenceGuard`: the latter counts readers but does not retain the
input-byte charge. `ExecutionOwnership::drop` locks `InvocationShared`, so remove/take
owned queue entries under the engine gate and drop them or call lifecycle code outside it.
Prove acyclic ownership between the server, engine and invocation state; a strong
`Shared -> Engine -> PendingTask -> ExecutionOwnership -> Shared` cycle is unacceptable.
A weak terminal-to-engine hook is one simple option. Capacity integration must use one
slot authority for a given dispatch path, not two independently updated counters.

### Retry and the max-input-references gap

The queued reference is retained under the record monitor at retry preparation, before the
retry ticket becomes visible. On dispatch, the physical reader is opened first, then the
queued reference is released. This closes the documented M2 gap: Java's queued lease counts
against `max-input-references`; the Rust direct scheduler currently does not retain one.

Consequences that must be recorded, not hidden:

- With `max-input-references = 1`, a queued initial admission cannot retain the queued
  reference (base 1 + queued 1 > 1). Java's `prepareForQueue` throws; the exact public
  mapping of that failure is a root decision (see open questions). The direct-mode behavior
  accepted in M2 (`INPUT_CAPACITY_EXHAUSTED` warm error at physical open) is unchanged when
  no queue feature is compiled.
- With a queue, a retry whose prior transport still holds a physical reader can be refused
  at queued retain (base + queued + physical) before the physical open; the source's
  `failInputPreparation` warm path applies when the physical open itself fails.

### Boundedness and retained ownership

- Queue store bounded by `max_pending` (10,000 default; `sync-queue.max-depth` in the
  `SYNC_QUEUE` profile). Per-function cap is `max(1, queueSize)`.
- Deadline/delayed sets are subsets of the store; the per-execution ticket map is untracked
  on settle/removal; drain names are bounded by registered functions.
- One scheduler task, one task per in-flight attempt, no long-lived per-ticket task. In-flight
  attempt handles are bounded by the executions/concurrency admission limits. Retry waiting
  is a ticket, not a task.
- Queued input references count against `max-input-references` and the global diagnostic
  gauge. Canonical input bytes are already charged by `input_bytes_global/per-function` until
  the last physical owner drops. Outcome bytes are charged by `outcome_bytes`.
- Queue metadata (ticket, task envelope, sequence maps) is bounded by `max_pending` but is
  **not** an aggregate heap measurement. M3 diagnostics must report logical gauges and RSS
  separately, and must not present `input_bytes_global`/`outcome_bytes` as total heap.

### Shutdown, expiry and deletion

- Shutdown stops admission, stops the scheduler, drains/aborts owned work, aborts in-flight
  attempt handles, releases logical/base/queued references, clears outcomes/idempotency and
  joins the worker within `shutdown_drain_ms`. It never drops physical input before the
  attempt future is aborted/dropped.
- Administrative expiry cancels the current attempt handle, marks `EXECUTION_EXPIRED` and
  settles; physical ownership follows the real drain.
- Function deletion retires capacity before `remove_all_for`, drains pending tickets as
  `FUNCTION_REMOVED`, leaves submitting attempts to the lifecycle, and clears draining state
  on re-registration. Old leases can only release their own generation.
- Waiter 408/disconnect only drops the waiter reservation; it never removes a ticket, aborts
  an attempt, or cancels a retry.

### Feature composition, configuration and diagnostics

- Add Cargo features `async-queue` and `sync-queue`. `build.rs` `IMPLEMENTED_MODULES` grows
  only when each feature is actually implemented; `xtask modules validate` already enforces
  `requires.oneOf` for autoscaler/concurrency-control and provider conflicts.
- Recognized keys when features are compiled:
  `nanofaas.scheduler.strategy`, `nanofaas.admission.profile`,
  `nanofaas.invocation.async-enabled`, `sync-queue.enabled`,
  `sync-queue.admission-enabled`, `sync-queue.max-depth`,
  `sync-queue.max-estimated-wait`, `sync-queue.max-queue-wait`,
  `sync-queue.retry-after-seconds`, `sync-queue.throughput-window`,
  `sync-queue.per-function-min-samples`.
  Precedence remains CLI (last wins) > environment > default; invalid values fail startup.
- When a queue feature is absent, the corresponding keys remain explicitly unsupported with
  the property name and the module area. Unknown `NANOFAAS_*` inputs remain fail-closed.
- `nanofaas.scheduler.strategy` absent: derive `per-function` if compiled, else the first
  available id. Explicit unknown id fails startup. The strategy switch is in-memory only; a
  restart uses the configured strategy again.
- `nanofaas.admission.profile` and `nanofaas.invocation.async-enabled` are Java `Environment`
  keys, not part of the accepted 72-key M2 inventory; root approved adding them to the
  queue-feature configuration surface, with the proven environment aliases and canonical
  precedence recorded by future config tests.
- `sync-queue.enabled` gates admission, not the engine. The engine exists from module load
  and keeps draining already-admitted work and its retries across a runtime disable. This
  subplan supports startup values; hot HTTP mutation belongs to `runtime-config` (M5).
- OpenAPI composition: core keeps the `:enqueue` 501; async feature removes it and adds 202
  `EnqueueResponse`; sync feature adds the 429 headers. Absent features leave the core
  document and diagnostics intact. D10 lowercase response header keys remain in force.

### Metrics and follow-on seams

- `WorkloadMetricsSource` (engine-backed): `queueDepth` = engine reserved count;
  `inFlight` = capacity in-flight; `effectiveConcurrency`; `dispatchableBacklog` = reserved
  count when the generation can dispatch, else 0. All O(1), no backlog scan.
- `WorkloadCapacityController` = capacity `set_effective_concurrency` (clamped to configured).
- Scheduler gauges/counters: active strategy (bounded by compiled ids), switch outcome and
  duration, queue pending/claimed/submitting/delayed/reserved. Do not tag by execution,
  ticket or generation.
- Sync queue metrics: `sync_queue_depth`, `sync_queue_capacity`,
  `sync_queue_admitted_total`, `sync_queue_rejected_total`,
  `sync_queue_rejected_by_reason_total`. Metric parity is part of the relevant queue
  acceptance, using the existing native metrics exposition; no new dependency is required.
  If a particular metric cannot be represented on that surface, record it explicitly rather
  than silently dropping it.
- `autoscaler` and `concurrency-control` are **subsequent M3 increments**, not part of this
  queue/scheduler subplan. This subplan exposes the seams they need; their feature selection
  must still be rejected by `ensure_buildable` until their own increments land. Do not
  describe them as M5 work or as permanently unimplemented.

## Decision provenance

Approved existing design (from `docs/superpowers/specs/2026-12-01-rust-port-design.md` and
`docs/ROADMAP.md`):

- M3 covers async-queue, sync-queue, scheduler, autoscaler and concurrency-control.
- Modules are internal Rust modules with features; no one crate per module; no duplicated
  engines; no default optional modules; exact selection validated.
- SDKs and Java remain read-only; all application tests local; no VM.
- D10 lowercase response header keys.
- Numeric footprint figures are exploratory; no correctness trade for MiB targets.

Root-reviewed decisions in this document:

- Feature names `async-queue`/`sync-queue`, no public `queue-core` feature.
- Native capacity/generation authority behind queue features; direct path untouched. The
  capacity task is reviewed separately; do not implement it in the index increment.
- Engine switch API in this subplan; HTTP scheduler switching is M5/runtime-config. Startup
  sync configuration in this subplan; hot PATCH is M5. No new public runtime-config stub.
- Using the already-resolved `ResolvedFunctionSpec.queue_size`; the four
  `nanofaas.defaults.*` keys are now implemented under approved D13 in M2. Do not duplicate
  their binding or validation.
- Adding `nanofaas.admission.profile` and `nanofaas.invocation.async-enabled` to the
  recognized queue-feature configuration surface, including the proven environment aliases.
- Queue metadata byte accounting kept separate from logical policy gauges; no aggregate heap
  claim.
- Pinned Java async/sync OpenAPI overlays are authoritative; adapt them with hashes rather
  than inventing a new composition language.
- Metric parity is included in relevant queue acceptance through the existing native
  metrics exposition; no new dependency.
- The first implementable assignment is the test-only pure-index foundation: private
  `#[cfg(test)]` module, no Cargo feature, no `build.rs`/`IMPLEMENTED_MODULES` change, no
  public API, no production binary content.

## Remaining open contracts

These remain genuinely unresolved; they do not block the pure-index increment.

D13 resolved the former function-default question: startup validation and all four keys
are accepted in M2 (`2e94c5d`). Queue caps consume the resolved `queueSize`.

1. **`max-input-references` at queued admission.** With a queue and cap 1, Java
   `prepareForQueue` throws before dispatch. The exact Rust failure mapping is a Task 3
   source/oracle investigation, not an index blocker. Do not invent a 429 at the identity
   boundary; preserve the source ordering and record the mapping once measured.

## Source authority and inventory

The full source/test hash inventory is in
[`docs/testing/m3-queue-scheduler-source-inventory.md`](../../testing/m3-queue-scheduler-source-inventory.md).
It pins the scheduler SPI, engine/store, capacity/generation, attempt/ownership, controller,
module and test sources read for this design. It is intentionally separate so the manifest
is not edited before implementation is accepted.

## Recommended first implementable assignment

**M3-1: pure scheduling index policy foundation, compiled only under `#[cfg(test)]`.**

Why first: it is independent of the remaining M2 work, has no HTTP/config/engine coupling,
and locks the highest-risk semantic contracts (per-function batch 2, shared global FIFO per
generation, blocked-head bypass, pure selection, idempotent removal, Java identity
validation) before concurrency and ownership are introduced. It also establishes the
ticket/generation value types the engine will later reuse.

Files (authorized, new or test-only):

- `crates/control-plane/src/scheduler.rs` — private module, compiled only with
  `#[cfg(test)]`; value types and both indexes. No production binary content.
- `crates/control-plane/src/lib.rs` — `#[cfg(test)]` declaration only.
- `crates/control-plane/tests/support/scheduler_index_policy.rs` — trace/conformance tests
  included with `#[path]` under `#[cfg(test)]`.

Do **not** add `async-queue`/`sync-queue` Cargo features, do not edit `Cargo.toml`, do not
edit `build.rs` or `IMPLEMENTED_MODULES`, and do not bypass `ensure_buildable`. The same
`src/scheduler.rs` file will later be wired with real queue features once integration is
assigned. This increment is foundation evidence, not delivered modules.

Acceptance:

- All 18 real oracle rows in `tools/java-oracles/scheduling-index-results.tsv` and all 8
  review-oracle rows in `scheduling-index-review-results.tsv` are compared programmatically,
  not by hand: per-function and shared batch order, pure selection/defer, blocked skip, absent
  remove, future head, same-name generations, duplicate identity, clear reuse,
  middle-removal turn, UTF-16 tie, attempt tie, queue-deadline ownership and future-head
  predicate skipping.
- Source-conformance edges: Java `isBlank` (not Rust `trim`) for execution ids, positive
  attempt, duplicate refusal before mutation, idempotent absent remove, `select` purity,
  `defer`/`advance_scan_window` no-ops, clear resetting turn state, per-generation predicate
  once, deep >64 blocked heads, UTF-16 execution-id comparison.
- Per-function groups by NAME; shared groups by GENERATION. Future-head blocking is asserted
  at index level; the engine-delayed-set distinction is documented separately, not asserted
  as an index property.
- No engine, no HTTP, no config, no manifest/SDK/Java edits; no new runtime dependency; no
  full workspace run.

The root already executed the oracle, so no additional Java probe is proposed. The pinned
oracle artifacts are preserved and used, not overwritten.
