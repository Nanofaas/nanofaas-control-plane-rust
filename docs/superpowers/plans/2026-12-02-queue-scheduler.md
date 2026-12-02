# M3 queue/scheduler implementation plan

> **For agentic workers:** use `superpowers:executing-plans` for bounded assignments.
> DeepSeek through Claude Code implements with explicit `--effort xhigh`; Codex reviews and
> verifies independently. The user's delegated continuous execution remains in force:
> milestone transitions do not require routine confirmation. Do not claim a milestone closed
> from an agent report; inspect the diff and run the checks.

**Goal:** implement the M3 **queue/scheduler subplan** without changing the SDK wire
contract, without enabling optional modules by default, and without regressing the accepted
core-without-modules behavior. This plan is not whole-M3 completion: `autoscaler` and
`concurrency-control` remain subsequent M3 increments, not M5/unassigned work.

**Architecture:** one shared scheduler engine and one pending-work store, strategy factories
contributed by queue features, a native generation/capacity authority, and queue ownership
integrated into the existing canonical-input and attempt lifecycle. The direct per-execution
coordinator remains the core path when no queue feature is compiled. No new crate, no
duplicated engine, no custom allocator, no router generator, no new runtime dependency.

**Tech Stack:** existing Rust/Cargo/Tokio/Axum/Serde workspace; standard collections; local
Python/HTTP harnesses. Java and the SDKs remain read-only.

**Spec:** [queue/scheduler design](../specs/2026-12-02-queue-scheduler-design.md).

**Source inventory:** [M3 source inventory](../../testing/m3-queue-scheduler-source-inventory.md).

**Entry gate:** accepted Rust HEAD `6407e4a`; `7358420` was the source-inspection baseline.
Java pinned at `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. M2 remains open. This plan may
start with the test-only index foundation independently of M2 closure; the open M2 items
below are dependencies, not silent assumptions. Root-executed index-oracle artifacts under
`tools/java-oracles/` are preserved and authoritative for the 18 primary and 8 review cases.

## Global constraints

- Do not edit M2 production/tests/docs, the contract manifest, the SDKs or the Java checkout.
  New M3 docs and new M3 source/test files are the only authorized outputs until an
  implementation increment is assigned.
- The first implementable increment is **test-only**: private `#[cfg(test)]` scheduler module,
  `#[cfg(test)]` declaration in `lib.rs`, and `tests/support` trace tests. Do not add
  `async-queue`/`sync-queue` Cargo features, do not edit `Cargo.toml`, `build.rs` or
  `IMPLEMENTED_MODULES`, and do not bypass `ensure_buildable` in that increment.
- Do not enable optional modules by default. `default = []` stays. Exact feature selection is
  validated; no implicit module activation through Cargo feature unification.
- Preserve the existing direct-dispatch core behavior when `async-queue`/`sync-queue` are not
  compiled: `:enqueue` 501, direct invocation dispatch, existing retry bound and ownership.
- Preserve SDK wire behavior and D10 lowercase response header keys.
- All execution tests local; no VM, no remote application testing. Unavailable runtimes are
  limitations, not passes.
- Bound queues, tasks and retained ownership. No unbounded retry queue, no per-ticket
  long-lived task, no silent acceptance of an unsupported feature.
- Queue credit and canonical-input queued reference follow the source order: queued reference
  acquired at admission/retry preparation; physical input opened **before** the queued
  reference is released.
- Waiter 408/disconnect does not cancel a shared execution, its retry or its ticket.
  Expiry/deletion/shutdown release exactly once and do not drop physical input early.
- Measure actual retained bytes separately from logical policy gauges. Do not present
  `input_bytes_global`, `outcome_bytes` or queue gauges as aggregate heap.
- No full workspace cargo run for this docs-only delivery. Future increments run focused
  feature-matrix tests, clippy and fmt; the no-feature workspace suite must remain green.

## Task 0 — Source contract freeze and inventory (this delivery)

**Files:** new only —
`docs/superpowers/specs/2026-12-02-queue-scheduler-design.md`,
`docs/superpowers/plans/2026-12-02-queue-scheduler.md`,
`docs/testing/m3-queue-scheduler-source-inventory.md`.

- [x] Pin the Rust and Java baselines; use `git show <pinnedcommit>:<path>` for hashes, not
  the mutable `HEAD`. Root independently verified all 150 hashes against the pinned commit.
- [x] Inventory the scheduler SPI, engine/store, capacity/generation, attempt/ownership,
  controller, module and test sources with SHA-256 hashes.
- [x] Use the root-executed index oracles under `tools/java-oracles/` (18 primary cases plus
  8 review cases against the pinned seven Java classes); they are real evidence, not an
  optional proposal, and are preserved rather than overwritten.
- [x] Record the real contracts: pure index scans, per-function batch 2, shared global FIFO
  per generation with blocked-head bypass, engine pass/claim/wake, reservation lifecycle,
  generation retire/re-register, admission profiles, sync admission, async HTTP response,
  queued-input ownership order, queue lifecycle events, waiter independence.
- [x] Record decision provenance and the precise open contracts for root review.
- [x] Propose the first implementable assignment and recommendation with tradeoffs.

Task 0 acceptance: design/plan/inventory exist; source hashes verified against the pinned
Java commit; no production/test/manifest/SDK/Java edit; no cargo test run for this docs-only
delivery. The inventory is intentionally not added to the manifest yet.

## Task 1 — Native generation/capacity foundation (private increment accepted)

Accepted after independent review: 27 capacity tests, 284 library tests, Clippy,
fmt, source inventory and unchanged SDK hashes. The actual standalone-registration
race was reproduced and corrected; cleanup in both drain orders and active
replacement preservation are independently covered. [Evidence](../../testing/m3-capacity-progress.md).

Files: private `src/capacity.rs`, cfg(test) declaration in `lib.rs`, and private
capacity tests. Reuses the single `scheduler::FunctionGeneration`. No queue
feature, production integration, build guard or manifest change. D15 retains
existing limits; no global dispatch cap is implemented.

The foundation covers generations, lifecycle, leases, effective/configured
limits, pauses and capacity callbacks. Reads are locking immutable snapshots;
callbacks execute outside locks. This is native behavior, not a literal Java
object/SPI port.

Before runtime integration in Tasks 3–5:

- Unify direct and queued work under one capacity/generation authority.
- Preserve the engine gate's leaf/readiness discipline; locking snapshots must
  not be substituted blindly for Java's lock-free observations.
- Run both queue feature combinations after real module integration. Private
  tests do not establish module availability or whole-registry parity.

## Task 2 — Pure scheduling index policies (first implementable assignment)

**Status:** accepted after independent Codex review: 191 library tests, Clippy, fmt,
source inventory and SDK hashes verified. [Evidence](../../testing/m3-index-progress.md).
Test-only foundation; not delivered modules.

**Files (authorized, new or test-only):**

- `crates/control-plane/src/scheduler.rs` — private module compiled only under `#[cfg(test)]`.
- `crates/control-plane/src/lib.rs` — `#[cfg(test)]` declaration only.
- `crates/control-plane/tests/support/scheduler_index_policy.rs` — tests included with
  `#[path]` under `#[cfg(test)]`.

Do **not** edit `Cargo.toml`, add queue features, edit `build.rs`/`IMPLEMENTED_MODULES`, or
bypass `ensure_buildable`. The same file is later wired with real queue features once
integration is assigned.

**Sources:** `SchedulingStrategy`, `SchedulingIndex`, `SchedulingTicket`, `TicketId`,
`PerFunctionSchedulingStrategy`, `SharedQueueSchedulingStrategy`; tests
`PerFunctionSchedulingStrategyTest`, `SharedQueueSchedulingStrategyTest`,
`SchedulerConformanceTest` (index-level half); root oracles
`tools/java-oracles/SchedulingIndexProbe.java`, `scheduling-index-results.tsv`,
`scheduling-index-provenance.json`, plus the review probe
`SchedulingIndexReviewProbe.java` and `scheduling-index-review-results.tsv`.

- [ ] Define one internal `FunctionGeneration { function: String, id: u64 }` (positive id,
  nonblank function) reused later by capacity; do not duplicate it in Task 1.
- [ ] Define `TicketId { execution_id: String, attempt: i32 }` with Java `isBlank` validation
  (not Rust `trim`) and positive-attempt validation. Do not widen the identity contract.
- [ ] Define `SchedulingTicket` with non-negative sequence, `enqueued_at`, non-null
  `not_before`, and optional `queue_deadline`.
- [ ] Define the `SchedulingIndex` trait exactly as the source: `add` refuses duplicates
  before mutating; `remove` idempotent; `select(now, runnable)` pure scan; `defer` no-op;
  default `advance_scan_window` no-op; `size`; `clear` resets identity/turn bookkeeping.
- [ ] Implement `PerFunctionIndex`: groups by function **NAME**, per-name FIFO, active order,
  turn cursor, batch 2, any successful remove counts a turn (including middle removal),
  documented cross-function out-of-band perturbation, blocked name skipped but not removed,
  future head blocks later ready work in the same name at index level, duplicate add
  rejected, clear resets.
- [ ] Implement `SharedQueueIndex`: groups by **GENERATION**, per-generation FIFO, head set
  ordered by `(sequence, Java UTF-16 executionId, attempt)`, select oldest runnable head,
  blocked head bypassed without mutation, future head blocks later ready work in the same
  generation, old-generation future does not block a new generation, runnable predicate once
  per generation per scan, `defer`/`advance_scan_window` no-ops, remove head advances,
  middle removal leaves head, duplicate add rejected, clear resets.
- [ ] Do not add a `withdraw()` method, rotation window, strategy factory/registry framework,
  or generic extension framework. Standard collections only; no new dependency.
- [ ] Use monotonic `Instant` (or an explicit internal tick consistent with the future
  engine); do not invent a new clock framework.

**Focused tests (write first, record RED):**

- Programmatic comparison of all 18 rows in `scheduling-index-results.tsv`: per-function and
  shared batch order, pure selection/defer, blocked skip, absent remove, future head,
  same-name generations, duplicate identity, clear reuse, middle-removal turn.
- Programmatic comparison of all 8 rows in `scheduling-index-review-results.tsv`: UTF-16 tie
  (per-function active order vs shared head order), attempt tie, queue-deadline ownership by
  the engine (the index still selects an expired ticket), and future-head predicate skipping.
- Java `isBlank` validation: ASCII whitespace rejected; NBSP/figure-space/narrow-NBSP-only
  ids accepted (they are not Java whitespace); positive attempt; zero/negative rejected.
- Duplicate add refused before mutation; absent remove idempotent; select purity; defer and
  advance no-ops; clear resets turn state and allows re-admission.
- Per-function cross-function out-of-band removal perturbs the turn as in the source.
- Shared per-generation predicate called at most once per scan, not once per ticket.
- Deep >64 blocked heads: a ready ticket behind them is still selected; empty scans do not
  reorder.
- Shared UTF-16 head order: supplementary id sorts before U+FFFF as Java does, unlike Rust
  `String` byte order.
- Per-function future head blocks same-name later ready at index level; shared future head
  blocks same-generation later ready. Document that the engine separately keeps delayed
  tickets out of the ready index; do not assert an engine property in the index tests.

**Commands (after sourcing `.local/toolchain-env.sh`):**

```
cargo test -p nanofaas-control-plane --lib --locked --offline scheduler
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline -- -D warnings
cargo fmt --all -- --check
```

Capture honest exit codes and logs under `.local/m3-index-*`; do not mask cargo errors with a
pipeline. No full workspace or SDK/TLS run for this isolated test-only foundation.

Acceptance: all 18 oracle rows and all 8 review-oracle rows match programmatically, and the
source-conformance edges pass; no engine/HTTP/config/manifest/SDK/Java edits; no new
dependency; no Cargo feature or production binary content.

## Task 3 — Engine admission/lifecycle and queue ownership

Split into 3a (store/engine/strategy registry) and 3b (invocation ownership/queue
integration) so each is independently reviewable.

### Task 3a — Pending store, engine pass, switch control

**Task 3a1 accepted:** private cfg(test) pending store with non-Clone payloads
and owned rejection/removal results. Independent acceptance: 21 store tests,
305 library tests, 16 executed Java observations matched, Clippy/fmt/inventory
and unchanged SDK hashes. [Evidence](../../testing/m3-pending-work-progress.md).
The private engine and worker are accepted below; switch control and runtime
integration remain open.
No queue module or feature availability follows from this store increment.

**Task 3a2 accepted after independent review:** private test-only admission/pass/
lifecycle engine using the accepted store, capacity and both indexes. Five root
regressions first failed and now pass after corrections to deadlines and panic
cleanup. Final independent verification: 693 workspace tests passed, zero failed,
three pre-existing ignored; Clippy/fmt/inventory and 262 unchanged SDK hashes.
[Evidence](../../testing/m3-engine-pass-progress.md). No worker, switch or runtime
wiring is delivered in this increment. Task 3a3 subsequently added the owned
worker/wake/stop protocol; 3a4 now adds hot switching and epoch/rebuild guards. These are sequencing
boundaries, not removed requirements.

**Task 3a3 accepted after independent review:** one caller-owned Tokio worker,
cancellation-safe close/join, wake sequence, bounded timers and cooperative yield.
Eight independent tests initially found five failures; root corrections removed
shared stop state and fixed error-backoff observation. Final evidence: 25 worker
tests, 718 workspace tests, zero failures, three pre-existing ignored, Clippy/fmt/
inventory and 262 unchanged SDK hashes. Two earlier catalog process-readiness
timeouts remain documented with unconfirmed cause. [Evidence](../../testing/m3-engine-worker-progress.md).
**Task 3a4 accepted after independent review:** private hot switching with claim epochs
and atomic index rebuild. Root found and corrected two observer-destruction failures;
24 switch tests and 742 workspace tests pass, zero failures, three pre-existing ignored.
Clippy, formatting, inventory and 262 unchanged SDK hashes verified.
[Evidence](../../testing/m3-engine-switch-progress.md). Next: Task 3b production capacity/
generation authority and queued invocation ownership/integration.

**D16 resolved:** on 2026-12-02 the user explicitly retained hot switching after
reviewing its NanoLab uses. The startup-only alternative is rejected; see
[decision](../../reviews/2026-12-02-startup-only-scheduler.md). Engine control
remains M3, HTTP runtime-config remains M5.

**Native gate ruling:** only allocation-free capacity readiness/generation reads
may acquire the capacity mutex while the engine gate is held. Capacity callbacks
run after its mutex is released, so no reverse edge is allowed. All acquisition,
submit, notifications and final payload/lease destruction happen outside the gate.
These observations are locking reads, never advertised as lock-free.

**Independent Java evidence:** `tools/java-oracles/EnginePassProbe.java` reproduces
24 ordinary observations and four separately labelled deadline diagnostics. In
particular, the 64-expiry batch can leave an already-expired ready ticket eligible
for dispatch in Java. Rust tests must not encode that diagnostic as desired
behavior: retain the bounded reap and prevent expired-ticket dispatch. Worker,
HTTP and transport behavior are not exercised by this probe.

**Files:** `src/scheduler.rs` (store, engine, registry, switch); `src/state.rs`,
`src/server.rs` (engine handle/start/stop); new `tests/scheduler_engine.rs`.

**Sources:** `PendingWorkStore`, `PendingEntry`, `EngineDispatch`, `EngineReadiness`,
`StrategyRegistry`, `SchedulerEngine`, `SchedulerSwitchException`, `EngineQueueSnapshot`,
`QueueObservation`; tests `PendingWorkStoreTest`, `SchedulerEngineDispatchTest`,
`SchedulerEngineSwitchTest`, `SchedulerSwitchRaceTest`,
`SchedulerEngineDeadlineGuardRegressionTest`, `SchedulerEngineBackoffTest`,
`SchedulerEngineQueueSnapshotTest`, `SchedulerEngineRemoveAllForGateDisciplineTest`,
`SchedulerConformanceTest`, `SchedulerModelTest`, `CapacitySignalWakesTheEngineTest`.

- [x] Implement the private `PendingWorkStore` reservation lifecycle and bounds.
  Future outside-gate admission observations remain advisory; serialized `offer`
  is authoritative. Runtime integration is still open.
- [ ] Implement one Tokio scheduler task with a `Mutex<EngineState>` gate and `Notify` wake;
  pass = reap <=64 deadlines, promote <=64 delayed, select one, claim, acquire lease outside
  the gate, commit/submit, finishSubmit. Park with 500 ms empty / 50 ms capacity-blocked
  safety bounds.
- [ ] Implement blocked generations, `yielding_after_throw`, per-execution ticket tracking,
  queue caps, draining set, drain listeners.
- [ ] Implement `remove`, `remove_all_for`, `remove_execution`, `dispose`, `start`/`close`;
  submitting tickets are left to the lifecycle.
- [ ] Implement `switch_to` with pre-gate validation, gate-held rebuild in sequence order,
  10,000-ticket and 50 ms caps, epoch commit, provisional-claim return, superseded clear,
  failed switch leaving the old strategy/reservations untouched.
- [ ] Implement `SchedulerControl::snapshot` and startup strategy validation.
- [ ] Implement an execution-gone hook used by terminal settlement.
- [ ] Add queue snapshot gauges: pending, claimed, submitting, delayed, per-generation
  (internal only; never execution/ticket/generation metric labels).

**Focused tests:** reservation survives claim/commit until finishSubmit; remove refuses
submitting; duplicate offer; snapshot pending order; one selection per pass; blocked
generation skipped until signal/park timeout; throwing callout yields next selection;
lease acquired after claim and released on remove/switch; switch both directions rebuilds in
sequence order; delayed and identical deadlines survive switch; rebuild cap/timeout; failed
preparation leaves old strategy; concurrent enqueue is before or after the switch; remove/
removeAll/removeExecution settle exactly once; terminal removal finds retry published during
submit; drain listener fires once; capacity signal wakes engine; dispose refuses restart and
admission; model test work conservation/invariants.

**Commands:**

```
cargo test -p nanofaas-control-plane --test scheduler_engine --locked --offline --features async-queue,sync-queue
cargo test -p nanofaas-control-plane --lib --locked --offline --features async-queue,sync-queue scheduler
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline --features async-queue,sync-queue -- -D warnings
cargo fmt --all -- --check
```

Acceptance: store/engine/switch contracts pass for both strategies; no HTTP route/config
change yet; direct mode unchanged.

### Task 3b — Queued input ownership and invocation integration

**Accepted bounded increment:** [3b1 shared generation ID allocation](2026-12-02-shared-generation-ids.md),
following accepted NotBlank prerequisite `73dcfe8`. Unifies the production registry and
private capacity allocator without changing physical admission. The production capacity
composition follows separately; [D17](../../reviews/2026-12-02-direct-generation-admission.md)
is resolved in favor of Java name-based initial dispatch with resource review. The strict
initial-identity refusal is not adopted.

**Task 3b2 accepted (`13f3de6`):** [production capacity](2026-12-02-production-capacity.md)
now supplies one shared authority to registry, invocation and catalog; 768 workspace tests
and local SDK/TLS/CLI/catalog checks passed. Next: close the queued-input error contract
and integrate queued ownership with the existing engine for the first usable async module.

**Files:** `src/invocation.rs`, `src/state.rs`, `src/registry.rs`; new
`tests/queue_ownership.rs`.

**Sources:** `ExecutionInputResources`, `RetainedInputLease`, `QueuedInputLease`,
`PhysicalInput`, `AttemptCoordinator.dispatchInternal/failInputPreparation`,
`AttemptCompletion.prepareRetry/publishRetry/concludeExhaustedRetry`, `ExecutionRecord`,
`ExecutionLifecycle`, `ExecutionStore.concludeQueued`; tests `AttemptCoordinatorTest`,
`QueuedAllocationTransitionTest`, `InvocationCapacityTest`, `ResourceQuota*`.

- [ ] Add queued admission: acquire/reserve the key claim (if keyed) but do **not** publish
  it; reserve logical execution + input bytes (base 1); insert live record; retain queued
  input reference (2) under the record monitor; run the admission action (enqueue ticket
  outside the monitor); on refusal abandon the claim, release the queued reference and roll
  back record/resources; only after admission succeeds call `publishAdmission()`. Do not
  publish the claim before `engine.enqueue`.
- [ ] Add queued dispatch: under the record monitor, check terminal/stale, open physical
  input (3), then release queued reference (2), mark running; spawn the attempt holding the
  physical guard, capacity lease and `Arc<ExecutionOwnership>`. On physical-open failure,
  release queued reference + capacity lease and conclude warm
  `INPUT_CAPACITY_EXHAUSTED`.
- [ ] Add queue retry preparation: under the monitor retain queued reference, prepare next
  task, set due time; publish outside the monitor with `not_before`; refusal releases the
  queued reference and concludes with the triggering answer (no invented capacity error).
- [ ] Carry the original invocation kind/readable flag through queued admission and terminal
  settlement. `readableAfterFinishing` is ASYNC **or** keyed: archive the full result for an
  unkeyed ASYNC execution with the long readable TTL (`properties.ttl` for readable, else
  `syncTtl`), not the compact keyless SYNC archive. Current keyed-only `publish_terminal`
  behavior is insufficient.
- [ ] Terminal settlement calls the engine execution-gone hook to remove pending retry
  tickets and release their queued references.
- [ ] Queue expired/removed/rejected callbacks release the queued reference first, then mark
  `QUEUE_TIMEOUT`/`FUNCTION_REMOVED`/`DISPATCH_REJECTED` and settle once.
- [ ] Preserve waiter independence: 408/disconnect only drops the waiter reservation.
- [ ] Preserve expiry/deletion/shutdown exact release; aborting an attempt drops the future
  and physical guard, never the input before the abort.
- [ ] Close the documented `max-input-references` queued-reference gap; record the cap-1
  failure mapping as an open contract (design §"Precise open contracts").
- [ ] Add `DispatchSpec.queue_size` from `ResolvedFunctionSpec`; per-function cap
  `max(1, queue_size)`.
- [ ] Keep the direct coordinator path compiled and unchanged when no queue feature is on.

**Focused tests:** base/queued/physical reference counts and gauge return to zero; physical
open before queued release (observable by a cap that admits only the physical reader);
physical-open failure warm path; retry queued retain and refusal; duplicate/stale callback
release once; terminal settlement removes a pending retry ticket; queue expiry/removal
release queued reference and conclude once; waiter 408 does not cancel the execution;
shutdown/expiry abort drains physical ownership; delete/re-register fences old tickets;
input bytes reservation persists until last physical owner drops; delayed poll of an unkeyed
ASYNC execution returns the full terminal result; ASYNC readable outcome expires at the
correct TTL (not the keyless SYNC archive TTL); terminal status GET returns the archived
contents; claim is published only after admission and abandoned on refusal.

**Commands:**

```
cargo test -p nanofaas-control-plane --test queue_ownership --locked --offline --features async-queue,sync-queue
cargo test -p nanofaas-control-plane --lib --locked --offline --features async-queue,sync-queue input_reference
cargo test -p nanofaas-control-plane --test lifecycle_capacity --locked --offline
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline --features async-queue,sync-queue -- -D warnings
cargo fmt --all -- --check
```

Acceptance: ownership ordering and exactly-once release pass; no early physical release; no
double logical release; direct-mode tests remain green.

## Task 4 — Async route and feature composition

**Files:** `src/api.rs`, `src/config.rs`, `src/startup_input.rs`, `src/openapi.rs`,
`build.rs`, new `src/openapi/async-queue.json`, `Cargo.toml`; new
`tests/m3_async_queue.rs`, `tests/m3_openapi_composition.rs`.

**Sources:** `InvocationController.invokeAsync`, `InvocationService.invokeAsync`,
`InvocationEnqueueSupport`, `EngineInvocationEnqueuer`, `AsyncQueueConfiguration`,
`async-queue/openapi.yaml`; tests `InvocationServiceAsyncReplayTest`,
`InvocationServiceRetryQueueFullTest`, `AsyncQueueContextTest`,
`AsyncQueueConfigurationTest`, `AsyncCapabilityStrategyIndependenceApiTest`,
`LegacySyncProfileSchedulerSwitchHttpTest`.

- [ ] Add `async-queue` feature; register the per-function strategy; implement the
  engine-backed enqueuer for `FUNCTION_QUEUE`.
- [ ] Resolve admission profile and `async_enabled` as in the source; `:enqueue` is 501 when
  the async capability is unavailable and 202 otherwise. The 501 is a **default** for
  profiles whose `asyncEnabled` defaults false, not an unconditional rule: an explicit
  `nanofaas.invocation.async-enabled=true` can enable it in a sync-only profile through the
  sync gateway. Core/no-queue remains unconditionally 501.
- [ ] Implement `:enqueue` keyed behavior: fresh -> 202 queued; live replay -> 202 queued
  with the same id; settled replay -> **202** carrying the terminal envelope even when its
  payload status is 500/404; gone -> 410 with `X-Execution-Id`; busy -> 409; budget -> 429.
  Ignore `X-Timeout-Ms`. Do not blindly reuse `invoke_response` HTTP status/marker/header
  construction; the source 202 accepted body has no explicit `X-Execution-Id` header.
- [ ] Route sync `:invoke` through the per-function engine when profile `FUNCTION_QUEUE`;
  keep direct dispatch for `DIRECT`; no unbounded queue.
- [ ] Keep profile, selection strategy and invocation kind independent. Do not wire async
  capability only to the compiled async module.
- [ ] Recognize queue config keys only when the feature is compiled; absent feature keeps the
  explicit unsupported diagnostic. Accept both proven environment spellings
  `NANOFAAS_INVOCATION_ASYNCENABLED` and `NANOFAAS_INVOCATION_ASYNC_ENABLED`, with the
  canonical no-hyphen spelling winning when both are present. Record future config tests.
  Do not enable `nanofaas.defaults.*`.
- [ ] Compose the async OpenAPI fragment from the pinned Java overlay (authoritative): remove
  the `:enqueue` 501, add 202 `EnqueueResponse`, add 429/500; core document unchanged when
  the feature is absent.
- [ ] Update `build.rs` `IMPLEMENTED_MODULES` only after the feature is actually implemented;
  xtask validation remains exact and no default module is enabled. Do not add a public
  runtime-config stub.
- [ ] Include metric parity for async queue behavior in acceptance, using the existing native
  metrics exposition; no new dependency.

**Focused tests:** async-only `:enqueue` 202; core `:enqueue` 501; async-disabled 501;
explicit async-enabled=true in sync-only -> 202 via sync gateway; keyed
replay/live/settled/gone/busy/budget; settled replay is HTTP 202 even for a 500/404
envelope; 202 does not gain an explicit `X-Execution-Id` header from the sync builder;
unkeyed ASYNC delayed poll/full archive/TTL/status GET; sync invoke queued through
per-function engine; function cap 429; profile/strategy/invocation-kind independence; env
alias precedence; metric parity via existing exposition; OpenAPI 202 vs 501 vs both;
absent-feature diagnostics; feature matrix compile for core/async/sync/both; no default
features.

**Commands:**

```
cargo test -p nanofaas-control-plane --test m3_async_queue --locked --offline --features async-queue
cargo test -p nanofaas-control-plane --test m3_openapi_composition --locked --offline --features async-queue
cargo test -p nanofaas-control-plane --test openapi_routes --locked --offline
cargo check -p nanofaas-control-plane --locked --offline --no-default-features
cargo run -p xtask --locked -- modules validate --modules async-queue
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline --features async-queue -- -D warnings
cargo fmt --all -- --check
```

Acceptance: async route/feature/OpenAPI behavior matches the source; core-without-modules
unchanged; no default optional module; no SDK edit.

## Task 5 — Sync wait admission and engine switching

**Files:** `src/queue.rs` (sync gateway, admission controller, `WaitEstimator`, config
snapshot), `src/config.rs`, `src/startup_input.rs`, `src/api.rs` (429 headers),
`src/scheduler.rs` (switch API), `src/openapi/*`; new `tests/m3_sync_queue.rs`,
`tests/m3_scheduler_switch.rs`.

**Sources:** `EngineSyncQueueGateway`, `SyncQueueAdmissionController`,
`SyncQueueAdmissionResult`, `WaitEstimator`, `SyncQueueConfigSource`,
`SyncQueueRuntimeDefaults`, `MutableSyncQueueConfigSource`, `SyncQueueProperties`,
`SyncQueueMetrics`, `SchedulerConfiguration`; tests `SyncQueueAdmissionControllerTest`,
`SyncQueueRuntimeLifecycleTest`, `SyncQueueRuntimeActivationRegressionTest`,
`SyncQueueEstimatorMaintenanceTest`, `EngineSyncQueueGatewaySettlementTest`,
`AdmissionStrategyIndependenceApiTest`, `SchedulerSwitchInvocationEquivalenceTest`,
`SchedulerStrategyConfigurationTest`.

- [ ] Add `sync-queue` feature; register the shared-queue strategy; implement the sync
  gateway and admission controller.
- [ ] Resolve `SYNC_QUEUE` profile when only sync-queue is compiled, or when explicitly
  configured; `enabled()` is gated on the profile, not on `sync-queue.enabled` alone.
- [ ] Implement depth rejection (`depth >= max_depth` -> DEPTH) and estimated-wait rejection
  with sub-second precision; a zero max wait rejects; admission disabled skips EST_WAIT.
- [ ] Implement the bounded WaitEstimator: 30 buckets, global + per-function rings, per-
  function fallback below min samples, bounded state table, idle maintenance task.
- [ ] Sync ticket deadline = `now + max_queue_wait`; retry `notBefore` at/after deadline ->
  TIMEOUT refusal; queue expiry -> `QUEUE_TIMEOUT`; 429 carries `Retry-After` and
  `X-Queue-Reject-Reason`.
- [ ] Set engine `max_pending` = `sync-queue.max-depth` in `SYNC_QUEUE`; otherwise 10,000.
  Per-function cap remains `max(1, queueSize)`.
- [ ] Runtime activation: engine exists from module load; `sync-queue.enabled` gates new
  admissions; already-admitted work and retries keep draining across disable. This subplan
  supports startup values; hot PATCH belongs to M5/runtime-config.
- [ ] Implement the engine switch API (`snapshot`, `switch_to`) with both directions,
  admission independence and restart persistence "restart" semantics. HTTP admin switching
  belongs to M5/runtime-config; do not add a public runtime-config stub.
- [ ] Compose the sync OpenAPI fragment from the pinned Java overlay: 429 headers for sync
  invoke.
- [ ] Absent sync feature keeps sync keys unsupported and `:enqueue`/sync admission absent.
- [ ] Include metric parity for sync admission/backpressure in acceptance, using the existing
  native metrics exposition; no new dependency.

**Focused tests:** depth rejection; EST_WAIT rejection; sub-second max wait; accepted under
limits; retry before/at deadline; queue expiry once; sync 429 headers; sync-only profile
enqueues 501; both-modules default profile keeps sync invoke off the sync queue; explicit
sync profile routes sync invoke through admission; runtime disable drains admitted work and
retries; re-registration admits again; estimator maintenance prunes idle state; switch both
directions preserves ids/results/queued work; unknown strategy fails startup; switch rebuild
caps/refusal; admission policy/capability unchanged across switch; metric parity on the
existing native metrics surface (no new dependency).

**Commands:**

```
cargo test -p nanofaas-control-plane --test m3_sync_queue --locked --offline --features sync-queue
cargo test -p nanofaas-control-plane --test m3_sync_queue --locked --offline --features async-queue,sync-queue
cargo test -p nanofaas-control-plane --test m3_scheduler_switch --locked --offline --features async-queue,sync-queue
cargo test -p nanofaas-control-plane --test openapi_routes --locked --offline --features sync-queue
cargo check -p nanofaas-control-plane --locked --offline --no-default-features --features sync-queue
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline --features async-queue,sync-queue -- -D warnings
cargo fmt --all -- --check
```

Acceptance: sync admission/backpressure/expiry and engine switching contracts pass for
sync-only and both-module profiles; admission profile/strategy are independent axes; absent
feature diagnostics/OpenAPI are correct.

## Task 6 — Subsequent M3 increments: autoscaler and concurrency-control

**Status:** outside this queue/scheduler subplan. These are **subsequent M3 increments**, not
M5/unassigned work. This subplan only exposes the seams they need; it does not claim their
implementation or acceptance.

**Files (future):** new `src/workload.rs` (traits and engine-backed source/controller);
`src/capacity.rs`; new `tests/workload_seams.rs`. Add the autoscaler/concurrency Cargo
features only in their own increments.

**Sources:** `WorkloadMetricsSource`, `WorkloadCapacityController`, `WorkloadMetricsBinder`,
`EngineWorkloadMetricsSource`, `AutoscalerConfiguration`, `ConcurrencyControlConfiguration`;
module descriptors.

- [ ] Expose `WorkloadMetricsSource` and `WorkloadCapacityController` seams (or native
  equivalents) in the core queue module.
- [ ] Implement engine-backed `queueDepth` = reserved count, `inFlight` = capacity in-flight,
  `effectiveConcurrency`, `dispatchableBacklog` = reserved when dispatchable else 0; all O(1).
- [ ] Implement capacity controller as clamped `set_effective_concurrency`; capacity opening
  wakes the engine.
- [ ] Keep the autoscaler and concurrency-control features rejected by `ensure_buildable`
  until their own M3 increments implement them. Module descriptors already enforce
  `requires.oneOf`; do not silently enable either.
- [ ] No provider/replica control in this subplan.

**Commands (future increments, not this assignment):**

```
cargo test -p nanofaas-control-plane --test workload_seams --locked --offline --features async-queue,sync-queue
cargo test -p nanofaas-control-plane --test scheduler_engine --locked --offline --features async-queue,sync-queue
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline --features async-queue,sync-queue -- -D warnings
cargo fmt --all -- --check
```

Acceptance (for the subsequent increments): O(1) workload readings and clamped capacity
control pass; no module feature is silently enabled; no provider work. Not claimed by this
subplan.

## Task 7 — Queue/scheduler subplan diagnostic and acceptance evidence

**Files:** new M3 diagnostic script/report (local, not versioned raw transcripts/benchmarks);
new `docs/testing/m3-queue-progress.md` only after evidence exists; no M2 doc edits. This is
evidence for the queue/scheduler subplan, not whole-M3 acceptance.

- [ ] Run a bounded local queue saturation/drain workload with async and sync profiles.
- [ ] Record offered/admitted/dispatched/expired/removed/completed counts; queue pending/
  claimed/submitting/delayed/reserved gauges; canonical input references; outcome bytes;
  waiter count; in-flight concurrency; RSS samples.
- [ ] Prove queues and tasks return to zero after drain/shutdown; prove retained input bytes
  release after physical drain; prove no ticket/task growth across repeated cycles.
- [ ] Report RSS and logical gauges separately; do not claim an aggregate heap budget or a
  final footprint.
- [ ] Re-run unchanged SDK/TLS/CLI integration where available; record unavailable runtimes
  separately. Verify SDK hashes unchanged.
- [ ] Rebuild core (no queue features) and async/sync/both independently; validate composed
  OpenAPI and absent-feature diagnostics.
- [ ] Codex reviews ownership, fairness, expiry/deletion/shutdown and feature composition
  before any M3 acceptance claim.

**Commands (future implementation; no numbers invented here):**

```
cargo test --workspace --locked --offline
cargo test -p nanofaas-control-plane --locked --offline --features async-queue,sync-queue
cargo run -p xtask --locked -- modules validate --preset core
cargo run -p xtask --locked -- modules validate --modules async-queue,sync-queue
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo fmt --all -- --check
```

Acceptance: bounded local evidence with raw artifacts/hashes and reproduction instructions;
explicit distinction between mocked contracts and real runtime integration; no M2 closure
claim; no whole-M3 closure claim (autoscaler and concurrency-control remain subsequent M3
increments); no final footprint claim.

## Dependencies on remaining M2

Can proceed independently of M2 closure:

- Task 1 capacity/generation, Task 2 index policies, Task 3 engine/store/queue ownership.
- Task 4 async route and feature composition (uses accepted idempotency, catalog, LOCAL and
  canonical-input ownership).
- Task 5 engine-level switching and sync admission with startup configuration.
- Task 6 workload/capacity seams.

Partial or blocked:

- **Function-default validation resolved:** D13 was approved and implemented in M2
  (`2e94c5d`). Task 3/4/5 consume the resolved defaults, including `queue_size`; do not
  duplicate their binding or validation.
- **HTTP scheduler switching**: belongs to `runtime-config` (M5); this subplan delivers the
  engine API only. Do not add a public runtime-config stub.
- **Sync-queue runtime mutation**: startup values in this subplan; hot PATCH is M5.
- **Outbound pool policy accepted:** use the canonical M2 pool configuration; complete
  workload/edge measurement remains open.
- **Aggregate edge byte budgets and complete M2 measurement** (M2 Task 5c): Task 7 can run a
  bounded diagnostic, but cannot claim an aggregate budget or close M2.
- **Complete M2 measurement**: not a gate for M3 implementation; do not present M3 evidence
  as M2 closure.

M2 remains open. Do not update the roadmap to say otherwise.

## Root-resolved decisions and remaining open contracts

Resolved by root (recorded in the design; do not re-open):

- HTTP scheduler switching is M5/runtime-config; this subplan implements the engine switch
  API only.
- Startup `sync-queue.*` configuration is in this subplan; hot PATCH is M5.
- Add `nanofaas.admission.profile` and `nanofaas.invocation.async-enabled` as recognized
  queue-feature keys, including proven environment aliases and canonical precedence.
- Use the resolved `queueSize`; the four `nanofaas.defaults.*` keys are already implemented
  and validated under approved D13.
- Async tickets have `queueDeadline = null`; only sync tickets get `max-queue-wait`.
- Metric parity is included in relevant queue acceptance through the existing native metrics
  exposition; no new dependency.
- Pinned Java async/sync OpenAPI overlays are authoritative; do not edit Java.
- No new public runtime-config stub.

Remaining genuinely open contracts (not blockers for the index increment):

1. `max-input-references` failure mapping at queued admission/retry preparation (source
   `prepareForQueue` throw vs warm `INPUT_CAPACITY_EXHAUSTED`): Task 3 source/oracle
   investigation; do not invent a mapping at the identity boundary.
Production capacity lock order was resolved and independently verified in Task 3b2
(`13f3de6`); keep callbacks outside outer locks when connecting the queue engine.

## First implementable assignment

**M3-1 (Task 2): pure scheduling index policy foundation, `#[cfg(test)]` only.**

Files: new `src/scheduler.rs` (private, `#[cfg(test)]`), `src/lib.rs` (`#[cfg(test)]`
declaration only), new `tests/support/scheduler_index_policy.rs` (`#[path]` test module).
Do not edit `Cargo.toml`, `build.rs`, `IMPLEMENTED_MODULES`, or public production modules.

Acceptance: all 18 oracle rows and all 8 review-oracle rows compared programmatically;
per-function batch 2 and
NAME grouping; shared global FIFO per GENERATION with blocked-head bypass; future-head
blocking at index level (engine delayed-set distinction documented separately); pure
selection; defer/advance no-ops; duplicate refusal before mutation; idempotent removal;
middle-removal turn; clear reset; Java `isBlank` and UTF-16 edge cases; no engine/HTTP/config/
manifest/SDK/Java edits; no new dependency; no Cargo feature or production binary content.

Task 1 (capacity/generation) is deferred for separate review; do not implement it in this
increment. The index foundation still produces the shared `FunctionGeneration` and ticket
types that Task 1 and the engine will reuse.

## Recommendation and tradeoffs

**Recommended:** incremental native port with one shared engine, feature-gated queue
strategies, a native generation/capacity authority, and queue ownership integrated into the
existing canonical-input/attempt lifecycle. Keep the direct coordinator untouched when no
queue feature is compiled. The first increment is the test-only index foundation; HTTP
scheduler switching and sync runtime mutation are sequenced to M5; autoscaler and
concurrency-control remain subsequent M3 increments.

Tradeoffs:

- Two admission paths coexist temporarily (direct vs queued); this is deliberate to preserve
  core-without-modules behavior and to keep the M3 increments reviewable. The shared
  ownership primitives (`InputReferences`, `ExecutionOwnership`, terminal publication) are
  reused, not duplicated.
- The queue store/engine adds code to the queue-feature builds but not to the core build; no
  new dependency and no duplicated engine.
- Deferring the HTTP switch means this subplan cannot claim `SchedulerSwitchHttpTest` parity;
  it claims engine-level switching only. The HTTP surface remains M5/runtime-config work; a
  partial namespace would expand this subplan and risks a half-module.
- Using resolved `queueSize` reuses the accepted D13 startup defaults and API validation;
  queue features add no second configuration authority.
- Closing the queued-input gap changes the `max-input-references=1` path under a queue; the
  exact failure mapping needs the root decision above, and the change must be documented, not
  hidden.

**Alternatives rejected:**

- Port the Java engine into a new crate: violates the no-one-crate-per-module constraint and
  duplicates integration/ownership work.
- Keep the per-execution coordinator and add a semaphore-based queue: cannot reproduce the
  per-function batch 2, shared global FIFO per generation, blocked-head bypass, queue
  deadlines or epoch switch semantics.
- Implement the full runtime-config module in M3 to obtain HTTP switching: expands scope and
  footprint beyond the authorized queue/scheduler foundation.
- Reuse a generic async queue crate: adds a dependency and does not reproduce the source
  index contracts.

## Review focus

1. Queued-input order: physical open before queued release; exactly-once release; base/
   queued/physical counts and gauges return to zero.
2. Fairness/FIFO: per-function batch 2 including the documented out-of-band perturbation;
   shared global FIFO per generation with blocked-head bypass; no generic FIFO/rotation.
3. Queue deadline, expiry, retry due/lifetime boundaries (expiry wins at equality); retry
   refusal concludes with the triggering answer.
4. Generation delete/recreate fences; old leases cannot touch a replacement; capacity retire
   before drain.
5. Feature composition: core 501/direct; async 202; sync admission; both-module profile
   independence; absent-feature diagnostics; OpenAPI; no default module.
6. Boundedness: pending store/per-function cap/task count/retained ownership after logical
   settlement; no unbounded retry queue.
7. Waiter 408/disconnect does not cancel shared execution/retry/ticket.
8. No false aggregate heap claims: logical gauges and RSS reported separately.


## Current assignment after D18 approval

D18 is approved: retry input-retain failure concludes with the triggering error,
as retry-publication refusal already does. No extra minimum reader limit or
startup warning is introduced. Initial queued input-retain failure remains the
source-traced generic 500 with admission rollback; physical-open failure remains
warm INPUT_CAPACITY_EXHAUSTED. Preserve the accepted direct core path.

Build-time composition is accepted in `77be4b8`. Tasks 3b3 and 4 now form one
usable async-queue delivery: activate the existing engine/worker, wire canonical
input ownership, readable async outcomes, actual HTTP/config/OpenAPI integration,
and exact module selection. Earlier test-only increment prohibitions are
superseded for this explicitly assigned delivery; no new foundation-only slice.
The detailed implementation/verification brief is
[async integration](2026-12-02-async-queue-integration.md).
