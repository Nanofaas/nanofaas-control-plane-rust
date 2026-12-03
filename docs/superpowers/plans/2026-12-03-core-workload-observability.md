# Core Workload Observability Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans task-by-task. DeepSeek is the authorized implementer; Codex owns final review. No implementer commit/push.

**Goal:** Expose the already-required generic path counters and workload gauges in the no-module core, preserving accepted queue behavior.

**Architecture:** Remove queue-feature-only gating from existing fixed lifecycle cells and applicable API hooks. Reuse the current exporter with an empty engine-reservation view when no engine is compiled; keep actual engine and sync-module metric families feature-scoped.

**Tech Stack:** Existing Rust std/Tokio/Prometheus text exporter. No new dependency or default module.

**Spec:** [Port design](../specs/2026-12-01-rust-port-design.md), [accepted generic metrics](../../reviews/2026-12-03-queue-admission-metrics-root-review.md), [accepted scalar counters](../../reviews/2026-12-03-outcome-counter-root-review.md). Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; accepted runtime `bed00aa`.

## Global constraints

- SDKs and Java read-only; tests local, no VM or inference-host application execution; DeepSeek xhigh.
- Existing six generic fixed cells (`admitted/refused/replayed` × `sync/async`) and workload fields only; no new map, history, logical generation label, metric-only runtime flag or dependencies.
- Preserve name-scoped counter lifecycle: owned registration zero, update preserved, removal hidden, replacement zero, late absent no-op.
- Core has no engine: queue depth/backlog zero for registered functions; physical inFlight and effective concurrency come from existing capacity authority. Verify the original core source wiring before assuming this mapping.
- Retain accepted queue behavior: gauge names are active owned names union names with engine reservations; physical drain alone does not retain removed names. No metric/publication order changes.
- BASIC/SOAK filters remain unchanged. ADVANCED and all timers are later required work, not claimed complete here. D20 timer-sum decision is pending and outside this task.

## Source and file responsibilities

- Read original Metrics generic path counters, InvocationService/ReactiveInvocationCoordinator admission/replay hooks, WorkloadMetricsSource/Binder and core/no-queue wiring. Record a concise event map in `.local/m3-core-workload-event-map.md` before edits.
- `capacity.rs`: make existing QueueCounters/QueueMetric/QueueFunctionSnapshot, entry cells, recording and snapshot available in core. Keep naming stable unless a narrowly useful rename actually reduces confusion; no broad refactor.
- `invocation.rs`: make the existing generic recorder available in core; preserve all locks and dispatch lifecycle.
- `api.rs`: enable existing direct admitted and once-per-request replay observations in core, including live/archived/gone replays. Preserve pending-key and lost-subscription retry behavior. Do not equate any 429 with generic refused: quotas/key budget/waiter saturation and engine publication are distinct. Core async501 does not become an invocation/admission.
- `management.rs`: one shared per-function gauge/counter exporter for every composition. Use an empty reserved-count collection in core. Engine aggregate gauges, scheduler_active/switch, and sync_queue families remain behind real module features. Avoid a duplicate core exporter or empty fake engine. Existing scalar nine-counter snapshots are untouched.
- Relevant tests: core zero/profile/lifecycle, real direct execution held until physical drain, callback logical completion, replay, quota vs admission, removal/re-registration; existing queue suites must retain all values.

## Steps and proof

### Task 1 — source mapping and missing-core regression

- [ ] Inspect original core/no-queue wiring, write focused event map and resolve any source conflict before implementation.
- [ ] Add a meaningful HTTP regression that fails on absent core path/gauge families; run it and capture actual behavioral RED (not a compilation error).
- [ ] Ungate existing lifecycle cells/recorder and exporter with minimal code; no new queue runtime in core.
- [ ] Enable applicable direct and replay hooks; preserve once-per-request counting and existing outcome/timeout counters.
- [ ] Run core regression GREEN and source-backed lifecycle/profile/physical ownership cases.

### Task 2 — compatibility matrix and handoff

- [ ] Add/check core BASIC (no effective-concurrency gauge) and SOAK (effective gauge), registered zero async path cells despite unavailable async route, correct physical inFlight and zero core queue depth/backlog.
- [ ] Exercise update/removal/re-registration, one admitted keyed invocation with multiple replays, timeout/callback physical drain, no second admission on retry, quotas excluded from refused as source requires.
- [ ] Run focused core/async/sync/both tests and existing queue-metrics/application-counter tests; fmt and Clippy lib/tests for affected combinations. Preserve actual exits, no masked pipelines.
- [ ] Write `docs/testing/m3-core-workload-progress.md` with source mapping, exact checks, files and limitations, root acceptance pending. Do not commit/push or modify root checker/review/ledger.
- [ ] Root reviews, adds independent child-process assertions, executes the stable-source final feature/Clippy/SDK matrix and accepts/commits/pushes. No repeated broad test runs without new source changes or unresolved failures.

The original exporter probe executes actual Metrics and profile behavior but
not runtime event placement. The workload probe has explicit source/fixture
boundaries. Keep these limitations visible. This task closes only the documented
core path/workload availability residue, not all observability, M3, timers,
profiles, autoscaler or concurrency control.
