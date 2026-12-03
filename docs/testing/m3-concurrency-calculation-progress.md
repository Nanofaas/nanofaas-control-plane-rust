# Concurrency calculation foundation — progress

Date: 2026-12-03. Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Accepted Rust runtime `1b93a66`. **Accepted after independent root review.** No public module,
Cargo feature, task, API/config property, metric, dependency, timer authority,
provider abstraction or runtime wiring was added. SDKs and Java remain
unchanged. No commit or push was made.

## Scope and source mapping

The private module `crates/control-plane/src/concurrency_control.rs` is declared
with `#[cfg(test)]` in `crates/control-plane/src/lib.rs`; it is compiled only in
tests. Per-function state is passed/owned, with no name maps, locks or
module-owned lifecycle.

- **Static per-pod** (`StaticPerPodConcurrencyController`): configured
  concurrency normalized to at least 1; no scaling config, null control or mode
  mismatch returns configured; target defaults to 1 for an unnormalized config;
  ready replicas floor at 1; `replicas * target` uses i64 and clamps to the
  configured ceiling; zero/negative targets and replicas follow the source.
- **Adaptive per-pod** (`AdaptivePerPodConcurrencyController` and
  `AdaptiveConcurrencyState`): target, cooldown timestamps, previous cumulative
  count/total, drifting baseline and configured ceiling. Defaults are target 2,
  min 1, max 8, up 30 s, down 60 s, high 0.5, low 0.15. Signed deltas use
  wrapping i64 subtraction; invalid deltas update the previous reading before
  returning `-1`; baseline starts at 0 and drifts by 1.002 per valid tick using
  Java `Math.min` NaN behavior; thresholds and cooldown edges use the source
  comparisons. Inactive mode calls return configured without clearing state.
- **Latency intervals** (`LatencyIntervals`): first sample empty; every sample
  replaces the previous reading before validity tests; nonpositive count/total/
  time deltas return empty; reset is replacing the state value.
- **Forecast** (`LoadForecast`): first reading is the observed rate; level 0.5,
  trend 0.3, damping 0.8; the returned value has a Java `Math.max(0.0, …)` zero
  floor while internal level/trend continue; reset is replacing the state.
- **Budget allocation** (`ConcurrencyDemand` and
  `ConcurrencyBudgetAllocator`): numeric demands normalize floor >= 1, desired
  >= floor and weight > 0 else 1; floors are granted first; weighted max-min
  redistribution preserves input order; i32 floor/budget sums and subtraction
  wrap; total weight uses the Java compensated double sum with ordinary-sum
  fallback on NaN; share uses `floor` then int cast. Floors may exceed the
  budget by source design (not D15).

## Original-source oracle

New finite oracle: `.local/m3-concurrency-calculation-oracle/` — 42 sequential
rows, 14 unchanged production classes, one Jackson annotation stand-in and the
cached `jakarta.validation-api-3.1.1.jar`; no Spring context, Micrometer,
timers, provider or runtime. `provenance.json` records every source/driver/
fixture/JAR SHA-256. `run.py` freshly extracts through `git show`, validates
hashes, compiles with an empty sourcepath and requires byte-identical output.
Fresh replay observed `{"observations": 42, "sha256":
"d988ceced7d436549fefb7bb3c386e728a53219c0696afc47ed90170373e6dba"}`.

Reused published oracles without rebuilding: allocator 15 rows
(`tools/java-oracles/concurrency-budget-allocation`), latency intervals 13 rows
(`tools/java-oracles/latency-intervals`), forecast 17 rows
(`tools/java-oracles/load-forecast`). The new oracle covers static/adaptive
boundaries and state behavior.

## RED then GREEN

Tests were written against the oracle outputs before implementation. The
behavioral RED run (`cargo test -p nanofaas-control-plane --lib --locked
--offline concurrency_control`) compiled successfully and ran 13 tests: 13
failed, 0 passed. Examples: static returned `0` instead of `12`; adaptive
returned `0` instead of `2`; latency interval returned `0.0` instead of `20.0`;
forecast returned `0.0` instead of `10.0`; allocator returned `[0,0]` instead
of `[4,6]`. This was assertion failure, not a compile error.

After implementation: 13 passed, 0 failed.

## Checks actually run (local, locked/offline)

- Focused `concurrency_control` tests: 13 passed, 0 failed.
- Control-plane library tests:
  - core: 464 passed, 0 failed, 1 ignored (465 run);
  - `async-queue`: 485 passed, 0 failed, 1 ignored (486 run);
  - `sync-queue`: 485 passed, 0 failed, 1 ignored (486 run);
  - both: 498 passed, 0 failed, 1 ignored (499 run).
- `cargo clippy -p nanofaas-control-plane --all-targets --locked --offline
  -- -D warnings`: passed for core, `async-queue`, `sync-queue` and both.
- `cargo fmt --all -- --check`: passed.
- New oracle fresh replay: 42 observations, exit 0, byte-identical.
- No SDK file changed; no production process, footprint or module-integration
  claim is made.

## Files

- `crates/control-plane/src/concurrency_control.rs` (new, test-only private
  calculations and focused tests).
- `crates/control-plane/src/lib.rs` (one `#[cfg(test)] mod` declaration).
- `.local/m3-concurrency-calculation-oracle/` (driver, sources, results,
  provenance, generation/replay tools, README).
- This progress document.

## Limits / root review pending

- Test-only foundation; no governor lifecycle, workload/capacity production
  hooks, observation snapshots, timers, ADVANCED profile, provider replicas or
  deployment defaults.
- D20/D21/D22 are explicitly approved but do not broaden this calculation
  scope; D22's minimum cap belongs to later SLO/SOJOURN integration.
- Nonfinite direct demand fixtures are library-scope only; no public-input
  validation or reachability claim.
- The static/adaptive oracle uses one annotation stand-in and one annotation
  JAR solely for compiling unchanged model records.
- Root must independently review algorithms, ordering, state ownership and
  helpers, rerun the oracle in a fresh directory, and verify the stable source
  before acceptance.

## Root acceptance

See [independent review](../reviews/2026-12-03-concurrency-calculation-root-review.md) for the additional 12-observation regression, fresh published oracle replay and final four-composition verification. The foundation remains test-only; runtime integration is outstanding.
