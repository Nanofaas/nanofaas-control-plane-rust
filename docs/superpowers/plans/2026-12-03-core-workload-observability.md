# Core Generic Path Counters Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans task-by-task. DeepSeek is the authorized implementer; Codex owns final review. No implementer commit/push.

**Goal:** Expose the generic path counters in the no-module core, preserving accepted queue behavior. Workload gauges remain queue-feature-scoped, matching Java wiring.

**Root scope correction (2026-12-03):** The original plan incorrectly assumed workload gauges existed in the no-queue runtime. `SchedulerConfiguration` is conditional on a `SchedulingStrategy` bean and contains the only production `WorkloadMetricsBinder` construction. The core fallback creates no binder. Initial gauge expectations and passing candidate tests are therefore not compatibility evidence. Correct them before acceptance; retain the six generic path counters, which original `Metrics` registers independently.

**Architecture:** Remove queue-feature-only gating from existing fixed lifecycle cells and applicable API hooks. Separate the existing generic counter export from queue-only workload export; keep all workload, engine and sync-module families feature-scoped. Do not construct an empty reservation map for core.

**Tech Stack:** Existing Rust std/Tokio/Prometheus text exporter. No new dependency or default module.

**Spec:** [Port design](../specs/2026-12-01-rust-port-design.md), [accepted generic metrics](../../reviews/2026-12-03-queue-admission-metrics-root-review.md), [accepted scalar counters](../../reviews/2026-12-03-outcome-counter-root-review.md). Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; accepted runtime `bed00aa`.

## Global constraints

- SDKs and Java read-only; tests local, no VM or inference-host application execution; DeepSeek xhigh.
- Existing six generic fixed cells (`admitted/refused/replayed` × `sync/async`) and workload fields only; no new map, history, logical generation label, metric-only runtime flag or dependencies.
- Preserve name-scoped counter lifecycle: owned registration zero, update preserved, removal hidden, replacement zero, late absent no-op.
- Core has no workload binder: do not expose queue depth, backlog, per-function inFlight or effective-concurrency gauges without a queue feature. Shared capacity still supplies existing runtime/aggregate metrics unchanged.
- Retain accepted queue behavior: gauge names are active owned names union names with engine reservations; physical drain alone does not retain removed names. No metric/publication order changes.
- BASIC/SOAK filters remain unchanged. ADVANCED and all timers are later required work, not claimed complete here. D20 timer-sum decision is pending and outside this task.

## Source and file responsibilities

- Read original Metrics generic path counters, InvocationService/ReactiveInvocationCoordinator admission/replay hooks, WorkloadMetricsSource/Binder and core/no-queue wiring. Record a concise event map in `.local/m3-core-workload-event-map.md` before edits.
- `capacity.rs`: make existing QueueCounters/QueueMetric/QueueFunctionSnapshot, entry cells, recording and snapshot available in core. Keep naming stable unless a narrowly useful rename actually reduces confusion; no broad refactor.
- `invocation.rs`: make the existing generic recorder available in core; preserve all locks and dispatch lifecycle.
- `api.rs`: enable existing direct admitted and once-per-request replay observations in core, including live/archived/gone replays. Preserve pending-key and lost-subscription retry behavior. Do not equate any 429 with generic refused: quotas/key budget/waiter saturation and engine publication are distinct. Core async501 does not become an invocation/admission.
- `management.rs`: one generic path-counter exporter for every composition. Workload gauges, engine aggregate gauges, scheduler_active/switch and sync_queue families remain behind real module features. No empty core reservation collection or fake engine. Existing scalar nine-counter snapshots are untouched.
- Relevant tests: core zero/profile/lifecycle, real direct execution held until physical drain, callback logical completion, replay, quota vs admission, removal/re-registration; existing queue suites must retain all values.

## Steps and proof

### Task 1 — source mapping and missing-core regression

- [x] Inspect original core/no-queue wiring, write focused event map and resolve any source conflict before implementation.
- [x] Add a meaningful HTTP regression that fails on absent core path-counter families; separately prove workload gauges absent in core; run it and capture actual behavioral RED (not a compilation error).
- [x] Ungate existing lifecycle cells/recorder and exporter with minimal code; no new queue runtime in core.
- [x] Enable applicable direct and replay hooks; preserve once-per-request counting and existing outcome/timeout counters.
- [x] Run core regression GREEN and source-backed lifecycle/profile/physical ownership cases.

### Task 2 — compatibility matrix and handoff

- [x] Add/check core BASIC and SOAK generic counters, registered zero async path cells despite unavailable async route, and absence of workload/engine/sync families in both core profiles. Queue-feature gauge behavior remains unchanged.
- [x] Exercise update/removal/re-registration, one admitted keyed invocation with multiple replays, timeout/callback physical drain, no second admission on retry, quotas excluded from refused as source requires.
- [x] Run focused core/async/sync/both tests and existing queue-metrics/application-counter tests; fmt and Clippy lib/tests for affected combinations. Preserve actual exits, no masked pipelines.
- [x] Write `docs/testing/m3-core-workload-progress.md` with source mapping, exact checks, files and limitations, root acceptance pending. Do not commit/push or modify root checker/review/ledger.
- [x] Root reviews, adds independent child-process assertions, executes the stable-source final feature/Clippy/SDK matrix and accepts/commits/pushes. No repeated broad test runs without new source changes or unresolved failures.

The original exporter probe executes actual Metrics and profile behavior but
not runtime event placement. The workload probe has explicit source/fixture
boundaries. Keep these limitations visible. This task closes only the documented
core generic path-counter availability residue (the proposed core workload expansion was rejected after source-wiring review), not all observability, M3, timers,
profiles, autoscaler or concurrency control.
