# Queue admission metrics implementation plan

> **For agentic workers:** Use `superpowers:executing-plans` task by task. DeepSeek implements with xhigh; Codex independently reviews and accepts. User delegation authorizes continuing without a routine approval checkpoint.

**Goal:** Expose Java-compatible per-function queue gauges and sync/async admission, refusal and replay counters for the usable async artifact.

**Architecture:** Reuse the production capacity registry as the lifecycle authority and store six fixed counters inside each capacity generation, under its existing mutex. Observe queue reservations from the existing maintained per-function counts. Derive exposition from these bounded snapshots; do not introduce a second metrics registry, lifecycle map, background task or dependency.

**Tech stack:** Existing Rust/Tokio/Axum and text Prometheus exposition. Official Java registry/component oracle is test tooling only.

**Spec:** `docs/superpowers/specs/2026-12-01-rust-port-design.md`; queue plan `2026-12-02-queue-scheduler.md`, Task 4 observability. Entry production `ce33c35`, current evidence `09647b3`.

## Global constraints

- SDKs and Java remain read-only; baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
- All execution tests local; no VM or remote application test.
- `default = []`; this increment is compiled only with `async-queue`, core exposition unchanged.
- No new dependency, public setting, quota, provider or runtime-config route.
- Keep D15 limits and D17 capacity/generation behavior. Metrics never acquire a lease or change admission results.
- Preserve BASIC/SOAK support: BASIC omits effective-concurrency series, SOAK includes it. ADVANCED support remains an explicit configuration residue.
- This completes the stated operational increment, not full Task 4/M3 metric parity. Aggregate enqueue/rejection/dispatch/outcome counters and timers/histograms remain tracked common-observability work; do not silently claim them implemented.

## Review focus

- A removed name must not regain counter storage from a late event or an unowned standalone capacity entry.
- A stale deletion notification must not erase a replacement generation's counters; avoid a separate name-keyed remove hook.
- Replay must count once before waiter reservation, including waiter refusal and lookup/subscription races.
- Claimed/submitting reservations must remain included in depth and retain gauge visibility until they drain.
- Failed/cancelled catalog transactions must preserve the existing commit semantics and avoid phantom series.

## Exact contracts and evidence

`tools/java-oracles/queue-metrics-export/` executed four unchanged Java sources with the real exporter; 15 scrapes were reproduced byte-for-byte. Use exact names `function_queue_depth`, `function_inFlight`, `function_effective_concurrency`, `function_dispatchable_backlog`, and `scheduler_active{strategy="per-function"}`. Escape label backslash, quote and newline; preserve Unicode. Source raw names need no guessed camel-case conversion.

Counters: `function_admitted_total`, `function_refused_total`, `function_replayed_total`, each with `function` and `path="sync"|"async"`; all six zero series appear for an active lifecycle-owned function. These counters are name-scoped at the Java admission/replay call sites. Do not invent completion attribution semantics here: completion metrics are not part of this increment.

`EngineWorkloadMetricsSource` uses maintained reserved count (pending+claimed+submitting), active capacity in-flight/effective, and reserved count only when active capacity can dispatch. Gauges exist for active registered names and draining names with engine reservations. Physical HTTP ownership alone does not preserve a deleted function's gauge. Per-metric observations are not an atomic global snapshot, as with Java pull gauges; avoid stale lifecycle caches.

Java's `InvocationExecutionFactory.replayOf` counts Live/Settled/Gone **before** the coordinator reserves a waiter. Native sync lookup can loop when subscription loses a race: a local per-request flag must prevent counting the same replay twice. Do not count only after successful subscription, which would miss quota-refused replays.

## Task 1 — Fixed counters and bounded workload snapshots

**Files:** `crates/control-plane/src/capacity.rs`, `pending_work.rs`, `scheduler_engine.rs`, `queue.rs`, optional private `queue_metrics.rs`, `lib.rs`; tests in `tests/support/queue_metrics_review.rs`.

**Interfaces:** Add a feature-gated `QueueMetric` with `Admitted(InvocationKind)`, `Refused(InvocationKind)`, `Replayed(InvocationKind)`; `QueueCounters` with three `[u64; 2]` arrays indexed by sync/async. `CapacityRegistry::record_queue_metric(&self, function: &str, metric: QueueMetric)` mutates only the active lifecycle-owned generation while holding the existing leaf mutex; absent/retired/unowned names are no-ops. It creates no map entries and invokes no callbacks. `QueueFunctionSnapshot` contains `lifecycle_owned: bool`, `in_flight: usize`, `effective: i32`, `can_dispatch: bool` and `counters: QueueCounters`. `CapacityRegistry::queue_metric_snapshot(&self) -> BTreeMap<String, QueueFunctionSnapshot>` snapshots current active capacity, including unowned capacity needed to interpret an already-draining gauge name. `SchedulerEngine::reserved_counts(&self) -> HashMap<String, usize>` and a same-signature `QueueRuntime` delegate clone the maintained per-function count map once, never enumerate tickets per function. `QueueCounters` names its arrays `admitted`, `refused`, `replayed`; these are the only six counters in this increment.

- [ ] Write and run failing component tests: six counters zero on install; events increment their intended cell only; repeated registration/PATCH keeps counters; removal/re-registration resets; unowned standalone acquisition and late events cannot create counter series; old-generation release/deletion cannot erase replacement values; failed catalog save leaves values unchanged.
- [ ] Implement the fixed fields and leaf operations. Reuse existing generation install/retire semantics; no separate `AdmissionMetrics` manager, capacity-check-then-metrics-map mutation or unconditional name deletion.
- [ ] Write tests proving reserved snapshots include pending, claimed and submitting and prune zero names; reuse the engine's existing test hooks, not production delay hooks.
- [ ] Run focused component tests. Keep all existing capacity/generation assertions intact.

## Task 2 — Admission accounting and management output

**Files:** `api.rs`, `invocation.rs`, `management.rs`; `tests/m3_queue_metrics.rs` and focused root-review tests.

**Interfaces:** `InvocationShared::record_queue_metric(&self, function: &str, metric: QueueMetric)` delegates to capacity. No new lock or owning reverse edge. Management snapshots reservation counts and capacity/counters with locks released between observations and before formatting.

- [ ] Add failing HTTP tests for BASIC/SOAK held physical work plus pending ticket, PATCH opening capacity, delete/re-register while old physical work drains, zero series on registration, current strategy, and escaped labels. `scheduler_active` reads the existing active-strategy observation; expose only registered strategy IDs, not a hard-coded active value.
- [ ] Emit gauge names from active lifecycle-owned names union engine reserved names. Values use current active capacity or zero; only lifecycle-owned active names emit counters. A deleted name with a claimed/submitting reservation remains observable until the reservation goes. Do not use the scanning global `snapshot_queues()` once per function.
- [ ] Add failing path-accounting tests: both sync and async fresh admission, full queue refusal, fresh/live/settled/gone keyed responses, DIRECT fresh async refusal, direct synchronous capacity refusal, caller timeout, waiter quota refusal after a replay, and a controlled Live-to-Settled subscription race. Initial cap-1 queued failure, validation, disabled async, busy key and key budget refusal do not count as queue admissions/refusals.
- [ ] Record successful queued admission immediately after successful engine enqueue, before attach/start/key publication. If a later stage fails, do not roll back that admission observation. Record refusal only on early advisory full or actual profile/engine enqueue refusal, not generic execution/input quota errors.
- [ ] Record direct sync admission after execution/input quota acquisition and before its capacity acquisition, including a subsequent physical-capacity refusal; it does not increment refused(sync). This preserves the Java call-site order.
- [ ] Count sync replay once on the first Live/Settled/Gone lookup, before waiter reservation; preserve a per-request flag across the native subscription retry loop. Async Live/Settled/Gone counts once. Retries/callbacks do not constitute fresh admissions or replays.
- [ ] Run the focused HTTP tests and check the recorded exporter names/filter/escaping. Add a concurrent scrape/admission/delete test with a finite timeout and bounded final series count.

## Task 3 — Independent acceptance

- [ ] DeepSeek runs locked/offline core workspace tests, all async tests, async+metadata composition tests, Clippy core/async/composed, formatting and SDK hashes; no commits/pushes.
- [ ] Codex reviews the final diff and event placement, runs independent real-process gauge/path cases and appropriate suites, and verifies SDK immutability. Root's `.local/check_queue_metrics_root.py` already fails against release `ce33c35` for missing per-function depth and missing path counters; its aggregate-queue-counter branch remains explicitly future work.
- [ ] Check steady and draining memory ownership: no historical-name map, no per-execution metric series, no new background task, no ticket scan per function. Do not claim a lock-free implementation or a global snapshot.
- [ ] Publish exact evidence and residual scope, then Codex commits/pushes the reviewed operational increment. Continue with the sync gateway and remaining tracked observability; do not mark M3 or full Task 4 complete.


## Acceptance record — 2026-12-03

The operational increment is accepted after [independent review](../../reviews/2026-12-03-queue-admission-metrics-root-review.md).
The review and [verification receipt](../../testing/m3-queue-admission-metrics-verification.json)
record actual coverage and limits rather than retrospectively claiming every
planned test technique: only the two missing-series independent RED cases were
observed before implementation, and the Live-to-Settled once-only check exercises
the helper rather than forcing an HTTP subscription interleaving. Seven independent
process cases, all three full test configurations and SDK integration passed.
Full Task 4/M3 and the explicitly deferred metric families remain open.
