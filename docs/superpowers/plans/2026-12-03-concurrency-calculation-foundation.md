# Concurrency calculation foundation

Status: implementation in progress after the original-Java defect probe.
No public module is enabled by this increment. D20/D21/D22 are now explicitly
approved; this does not broaden the already assigned calculation scope.

**Goal:** Port the source-backed calculations needed by concurrency-control,
without a governor task, timer authority, provider abstraction or partial public
feature. DeepSeek implements; Codex reviews and verifies independently.

**Baseline:** Java `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; accepted Rust runtime
`1b93a66`. SDKs and Java remain read-only. Tests local, no VM or inference-host
application execution. Cargo locked/offline with the installed toolchain.

## Scope and design

A small private `concurrency_control` module, compiled only in tests until its
runtime integration is complete, follows the existing private-foundation pattern.
Do not add a Cargo feature, dependency, public API, config property, metric or
background task yet. No crate or trait per Java class.

Include these directly needed calculations:

1. Static per-pod effective concurrency, using the existing native FunctionSpec
   and scaling/concurrency-control config. Preserve the source default target 1
   for an unnormalized config, mode mismatch/no config fallback, replica floor 1,
   and configured concurrency ceiling. Deployment normalization is separate.
2. Adaptive per-pod calculation and its per-function state: target, cooldown
   timestamps, previous cumulative count/total, and drifting latency baseline.
   Preserve first-reading behavior, invalid-delta re-baselining, threshold and
   cooldown boundaries, target updates and configured ceiling.
3. Per-function latency interval state. First sample is empty; every sample
   replaces the previous reading, including rejected deltas and clock rollback.
4. Per-function damped Holt forecast state, preserving arithmetic and zero floor.
5. Numeric demand normalization and weighted budget allocation, preserving floors,
   saturation/rounding and input-order remainder behavior.

State belongs to a function, not to an execution. Pass/store compact per-function
state values rather than recreating the Java class-specific name maps and locks.
The eventual governor will own lifecycle and serialization. Reset by dropping or
resetting the state; test independent functions and fresh state after removal.
Do not assume changing modes should discard previous mode state: Java retains it
until removal or observed generation change.

For allocation, a slice of numeric demands and a parallel grant vector can avoid
name cloning/maps. The future caller's catalog observations have unique names;
retain input order and let the caller associate output indices with those names.
Function-name validation remains with the existing catalog/API authority. Do not
introduce a duplicate name parser merely to emulate a Java record constructor.

Match Java arithmetic where it affects results: signed integer differences and
budget sum/subtraction, casts, Math.round versus Rust round if used, and the
compensated DoubleStream.sum used for total weight. Use tiny std-only helpers;
no generic numeric framework. Nonfinite direct-constructor fixtures are a
library scope, not proof of valid API inputs or a new validation policy.

## Deliberate exclusions

SLO estimator and SOJOURN bounds are excluded from this bounded increment.
The source defect probe has been reviewed and D22 explicitly approves capping
the minimum to the configured ceiling; apply that in their later integration. Autoscaler calculations belong to a separate
provider-oriented increment; do not expand this task to every class in the
analysis report. No public FIXED/STATIC-only module: all required modes and real
observations must exist before concurrency-control is advertised as usable.

D20 explicitly approves u128 timer sums. These calculations accept explicit
numeric samples and do not implement timer accumulation. ADVANCED, timer
export, observation snapshots, governor lifecycle, workload/capacity production
hooks, provider replicas and deployment defaults remain required later work.
No rejected D15 hard global physical-dispatch limit is introduced: the existing
budget allocator deliberately grants floors even above its configured budget.

## Verification and tasks

- [ ] Read the five original calculation implementations and their tests; record
      concise source/default/arithmetic mapping before editing Rust.
- [ ] Reuse the published original allocator (15 rows) and latency-interval
      (13 rows) and forecast (17 rows) oracles. Add a finite original-source
      oracle for static/adaptive boundaries, using unchanged production classes and exact,
      declared dependencies/fixtures. Root must be able to replay it freshly.
- [ ] Write meaningful failing native tests against original outputs, then
      implement the private calculations. Do not present a compile error as
      behavioral RED or generate expectations with the new Rust implementation.
- [ ] Cover no-config/mode mismatch, configured ceiling, negative/zero replica
      observations, initial/no-completion/reset readings, exact cooldown edges,
      drifting baseline, min/max updates, weights/floors/remainders, and separate
      state/reset. Use source-backed cases rather than redundant implementation
      mirrors. Keep nonfinite/public-input claims separate.
- [ ] Run focused tests, existing control-plane library tests in core/async/sync/
      both compositions, all-target Clippy for affected compositions, and fmt.
      No SDK edit, no production process/footprint claim for test-only code.
- [ ] Handoff source map, exact tests, oracle provenance and limits. No commit,
      push or root-owned file edits by implementer.
- [ ] Root reviews algorithms, ordering, state ownership and helpers; reruns new
      oracles in a fresh directory, adds independent boundary checks if needed,
      verifies stable source and accepts/commits/pushes the bounded foundation.

Existing references:
[allocator oracle](../../../tools/java-oracles/concurrency-budget-allocation/README.md),
[interval oracle](../../../tools/java-oracles/latency-intervals/README.md),
[forecast oracle](../../../tools/java-oracles/load-forecast/README.md),
[port design](../specs/2026-12-01-rust-port-design.md).
