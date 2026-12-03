# Concurrency governor integration implementation plan

> **For agentic workers:** apply executing-plans to the bounded tasks below. The user has selected DeepSeek via Claude, xhigh, with Codex independent review; proceed without routine approval checkpoints.

**Goal:** make all five concurrency-control modes operate on real queue capacity and accepted timer observations.

**Architecture:** one owned serial governor task, compact catalog snapshots and generation-fenced capacity updates. Reuse the existing capacity generation as owner of optional controller state and last exported decision; avoid a second name registry and removal hooks. Retain each inactive strategy's state until retirement; discard it at retirement even when old physical leases drain.

**Tech stack:** existing Rust/Tokio workspace, no new dependencies.

**Spec:** `docs/superpowers/specs/2026-12-01-rust-port-design.md`; approved D21/D22 in `docs/reviews/2026-12-03-controller-invalid-config.md`.

## Global constraints

SDKs and sibling Java checkout remain read-only. Baseline Java `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Local execution only; no VMs. `default = []`; concurrency-control requires at least one queue feature. No new physical dispatch cap (D15 rejected). No provider implementation or framework for hypothetical providers in this increment. EXTERNAL/LOCAL have one replica; unavailable managed records receive no invented reading. Preserve scheduler hot switching.

## Review focus

- Delete/re-register while a cycle holds a snapshot: no old state/decision reaches the replacement (Task 2).
- PATCH changes bounds while observations are unchanged: apply current configured ceiling, preserve inactive mode history (Tasks 1–2).
- Caller cancellation, shutdown and task drop: no detached governor or ownership cycle (Task 2).
- Budget floors exceed shared budget: preserve Java allocation semantics, not an admission cap (Tasks 1–3).
- Default/malformed module properties and absent-feature builds: no silent acceptance of unavailable functionality (Task 3).

## Task 1 — Complete finite calculations

Files: `crates/control-plane/src/concurrency_control.rs`, its focused test support if needed.

- [x] Add failing finite tests from `tools/java-oracles/slo-sojourn/results.tsv` and existing calculation/interval/forecast/allocator oracles. Inputs must mirror the driver, including grant feedback and mode inactivity; do not merely assert a duplicated formula.
- [x] Implement SLO and SOJOURN using caller-owned state, reuse interval and forecast helpers. Preserve Java two-stage round-to-long/narrow-to-int and numeric boundaries where observable.
- [x] Add D22 regression: configured concurrency 4, minimum 10, maximum absent or 6 => valid bounded demand/grant no greater than 4, both BUDGETED and SOJOURN. Clamp floor to configured ceiling BEFORE optional max. Keep original saved configuration unchanged.
- [x] Run targeted library tests offline; preserve all previously accepted calculation tests. Source behavior remains authoritative except approved D21/D22.

## Task 2 — Actual governor lifecycle and capacity

Files: `crates/control-plane/src/{concurrency_control,capacity,registry,state,lib}.rs`; focused controller test support.

- [x] Add failing tests for delayed first cycle, all five modes, generation retirement/replacement, bounds PATCH, inactive-mode state retention, shutdown/drop, and queue wake on increased capacity.
- [x] Add a compact registry control snapshot containing only generation, name, concurrency, queue size and optional control config, restricted to available functions. Do not clone entire function specs/env/commands on each tick. Keep existing catalog order; Java does not guarantee Map iteration order, so do not emulate JVM randomization.
- [x] Put optional boxed strategy state and optional last decision in existing capacity generation ownership under the feature. Retain independent adaptive/SLO/sojourn state across strategy switches; clear it at retirement. Reuse generation-fenced timer scalar observations; never clone histogram buckets to run a controller.
- [x] Compute with brief locks; no external callbacks, notifications or async awaits under capacity/registry locks. Collect budget demands then allocate once outside locks; generation-check actual grant application and feed accepted grant into SLO state. Do not recreate state from a stale snapshot. A PATCH ceiling is authoritative at application time.
- [x] Promote a generation-fenced effective-capacity setter reusing current authority and notify outside lock when newly dispatchable. Decreasing limits must not cancel held physical leases.
- [x] Implement one serial fixed-rate task with first tick after the full interval and Java catch-up semantics. Use existing worker lifecycle pattern: close aborts and joins, cancelled close remains safe, Drop aborts, task does not retain its owner cyclically.
- [x] D21 selects FIXED when mode is omitted/null without changing JSON. FIXED/STATIC/ADAPTIVE query available replica information (current supported targets one); BUDGETED/SOJOURN do not require replicas. Skip unavailable managed records.
- [x] Validate actual timer-driven adaptive/SOJOURN decisions and budget allocation. Use deterministic clocks/fixtures for formulas; process tests prove real timers/capacity/queues, not only mocked observations.

## Task 3 — Feature, properties, metrics and composition

Files: `crates/control-plane/Cargo.toml`, `crates/control-plane/src/{config,startup_input,management,lib,concurrency_control}.rs`, `xtask/src/lib.rs`, existing composition/config tests and focused controller tests.

- [x] Add failing tests for feature requirements, all three properties, all five metric labels, lazy registration, BASIC exclusion, removal/replacement.
- [x] Enable optional `concurrency-control` without enabling queues implicitly; require async-queue or sync-queue at Cargo and composer boundaries. Default core remains unchanged; include effective module in metadata and exact compositions.
- [x] Bind canonical properties using existing Spring numeric parsers and config precedence: nullable Long poll-interval-ms positive else 5000; nullable Integer default-target-in-flight-per-pod positive else 2; nullable Integer total-budget positive else max(8, availableProcessors*4). Oracle records blank/null, whitespace error, hex/sign/range behavior. Do not hardcode this machine's CPU count. Explain any unavoidable CPU-discovery semantic difference before acceptance.
- [x] Preserve the actual role of defaultTarget: coordinator adaptive fallback only; raw STATIC missing target uses 1 for capacity but exports target gauge 0. FIXED target gauge 0; adaptive current target; BUDGETED/SOJOURN actual grant. Deployment resolver normalization is separate provider work; never normalize EXTERNAL/LOCAL configs as deployments.
- [x] Export lazy `function_target_inflight_per_pod` and `function_concurrency_controller_mode` (five one-hot labels) from generation-owned last decision, only ADVANCED/SOAK. Reuse existing renderer metadata conventions. Clear visibility on retirement; replacement starts without decision metrics.
- [x] Validate core/async/sync/both without controller and async+controller, sync+controller, both+controller. Invalid controller-only build/composition must fail intentionally. Existing unsupported module inputs remain explicit errors.

## Task 4 — Independent acceptance and diagnostics (Codex)

- [x] Review DeepSeek diff and lifecycle/locking paths; verify no SDK/Java modifications or new dependencies. Fix concrete findings, not speculative abstractions.
- [x] Run relevant unit/integration suites and all-target Clippy/fmt for valid compositions, existing queue/timer process checks, controller real-process checks, HTTPS and both SDK probes. Record exact commands/results and source hashes.
- [ ] Run release composition from accepted clean source, binary size and bounded local controller workload/retirement measurement. Distinguish partial port, sampled RSS and full edge certification.
- [x] Update README, ROADMAP and concise verification/progress evidence. Codex alone commits/pushes accepted work. No completion claim from an agent report alone.

## Handoff rules

DeepSeek owns implementation/test changes for Tasks 1–3, plus a concise ignored progress report. Codex owns independent checkers, review, publication and commits. One inference at a time, explicit xhigh. Report a concrete architectural blocker promptly; routine implementation choices are delegated. Do not publish a partial public module with only some modes working.
