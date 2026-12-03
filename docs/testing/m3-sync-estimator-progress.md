# M3 sync wait estimator — component progress evidence

Date: 2026-12-03. Baseline `f1ee7cd`; binding plan
`docs/superpowers/plans/2026-12-03-sync-queue-integration.md`; approved D19
review `docs/reviews/2026-12-03-estimator-bucket-identity.md`. Pinned Java
baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

This is the bounded Stage 2 estimator foundation only. It is compiled under
`#[cfg(test)]` and is not wired into production. No sync module, gateway,
configuration surface, metrics or usable `sync-queue` artifact is claimed.
SDKs and the pinned Java tree were not modified. No dependency, Cargo feature,
build/manifest, public API, queue or transport change was made. No commit or
push was performed.

## Delivered files

| File | Change |
| --- | --- |
| `crates/control-plane/src/sync_wait_estimator.rs` | New private estimator |
| `crates/control-plane/tests/support/sync_wait_estimator.rs` | New component tests |
| `crates/control-plane/src/lib.rs` | +10 lines: `#[cfg(test)]` module links only |

## Source semantics preserved

- Exact epoch time is an explicit `EpochTime { seconds, nanos }` input. No
  process-start-relative origin, no shifted bucket boundaries and no generic
  clock trait.
- Java `advance` clamping is preserved: seconds are clamped against
  `±MAX_SECONDS` (`Long.MAX_VALUE / 2 / 1_000_000_000`) **before** nanos are
  added, then the global monotonic maximum is kept. A backwards reading cannot
  revive an expired sample.
- Window math uses floor division for the current/overlapping bucket and
  ceiling division for the first fully-inside bucket, including negative epoch
  timestamps (`div_euclid`/`rem_euclid`).
- `window_nanos` is the exact signed total from
  `boot_duration::ParsedDuration::Nanos(i128)`; no second duration parser was
  added. The throughput divisor keeps the original signed seconds floor, at
  least one whole second.
- Representable windows clamp to `[0, MAX_NANOS]`; a Java `toNanos` overflow in
  either direction selects `MAX_NANOS`. Bucket width is
  `ceil(window / 30)` with a minimum of one nanosecond.
- Exactly 31 fixed slots (`30` buckets plus one straddling slot), count
  saturation at `u32::MAX`, retention snapshots saturated to `i32::MAX`.
- Lower-window function sample threshold, global upper-window fallback,
  full-live-table refusal for an unknown function, lazy bounded state creation
  (default 8,192 states), on-demand idle eviction, `maintain` accepting a
  supplied timestamp, and removal retaining global history.
- The constructor rejects only a zero state cap, matching the original
  constructor. `perFunctionMinSamples` positive validation is left to future
  configuration; the estimator does not invent that constraint.

## Approved D19

Each slot stores the full signed bucket identity rather than Java's lossy
32-bit tag. The 22 ordinary `sync-wait-estimator` rows and the 12
`sync-window-edges` rows are unchanged. The four reproduced issue #294
diagnostic observations deliberately diverge from the buggy Java output: the
native expectation is the intended `Infinity, 1.0` last two values, not Java's
`1.0, Infinity`. The test is labeled as a deliberate D19 divergence and checks
that expired samples stay expired while fresh samples are counted.

## Test inventory

19 tests: 16 in `tests/support/sync_wait_estimator.rs` plus 3 internal
white-box tests for full bucket identity, `u32` count saturation and `i32`
retention saturation.

The 22-row probe mirrors the original driver sequence. The 12 window-edge
observations use a fresh estimator for each offset; each starts with the same
original sample. Both parse recorded expectations programmatically from:

- `tools/java-oracles/sync-wait-estimator/results.tsv` (22 rows)
- `tools/java-oracles/sync-window-edges/results.tsv` (12 rows)

Additional behavioral tests cover negative epochs, positive and negative
epoch-second clamping (distinguishing clamped-by-second from naive
total-nanoseconds behavior), exact bucket boundaries and straddling, zero and
negative windows, bounded-table idle eviction, removal with global-history
preservation, monotonic rollback, and the nonpositive state-cap constructor
error.

## Checks actually run

The harness blocks `source`, so every Cargo command used the explicit
environment values matching `.local/toolchain-env.sh` (`CARGO_HOME`,
`RUSTUP_HOME`, `ZIG_*`, `PATH`, `CC`, `CXX`, `AR`,
`CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`,
`CARGO_INCREMENTAL=0`). All Cargo commands were `--locked --offline`. No
pipelines were used, so exit statuses are the real command statuses.

| Check | Result |
| --- | --- |
| Focused RED before implementation: `cargo test -p nanofaas-control-plane --lib --locked --offline sync_wait_estimator` | Exit 101, `E0583: file not found for module sync_wait_estimator` |
| Focused estimator tests after implementation | 19 passed, 0 failed, 420 filtered out, exit 0 |
| Complete core library: `cargo test -p nanofaas-control-plane --lib --locked --offline` | 438 passed, 0 failed, 1 ignored, exit 0 |
| Complete async-queue library: same with `--features async-queue` | 456 passed, 0 failed, 1 ignored, exit 0 |
| `cargo clippy -p nanofaas-control-plane --all-targets --locked --offline -- -D warnings` | Passed, exit 0 |
| Same clippy with `--features async-queue` | Passed, exit 0 |
| `cargo fmt --all -- --check` | Initially exit 1 with diffs in the two new files; `cargo fmt --all` applied (only those two files changed); re-check passed, exit 0 |
| Focused tests with `-- --nocapture` | 19 passed; layout printed |

No async runtime tasks are introduced by this component, so no `JoinError`
settlement path is added or swallowed. No broad HTTP, SDK or release tests were
run because the estimator is not production-wired.

## Measured layout

From the focused `--nocapture` run:

- `Slot`: 16 bytes (`i64` full bucket identity + `u32` count + padding)
- `Ring`: 496 bytes (`31 × 16`)
- `EstimatorState`: 552 bytes (one global ring, one `HashMap` handle,
  `i64` latest timestamp)

These are `size_of` values for the fixed structures only. `HashMap` buckets,
`String` function names, allocator overhead and process RSS are deliberately
excluded. No RSS, throughput or steady-state allocation promise is made; the
component tests only establish that an existing function-state update adds no
event history. New function-state creation allocates its name and map entry,
bounded by the configured state cap.

## Source hashes

| Artifact | SHA-256 |
| --- | --- |
| `crates/control-plane/src/sync_wait_estimator.rs` | `cd64b6b4813e5b724de12faf3454fa522d0cdfb22a8dca0e0aaa7a12eb81440c` |
| `crates/control-plane/tests/support/sync_wait_estimator.rs` | `3f8fafe027e489636616ff2fcc628c34dc01478da1f79df0ae4011c33140162e` |
| `crates/control-plane/src/lib.rs` | `529c1975bf0ef20475aa6616d59a7c3a41bf0d0ac09396490228b694e7603238` |
| Oracle `sync-wait-estimator/results.tsv` | `0eebfbe03e6393ec4ec110aa93161938e000859562cb62cdc7c8d51c4fd752ac` |
| Oracle `sync-window-edges/results.tsv` | `c5a076e8c1ec2b63b23c47aa674f0e57b3d5f599887744526f91124419eda54a` |
| Pinned Java `WaitEstimator.java` | `c7f21edb136dcd4fc36a821fc66799e732e63f74111cd26ef70e5a61a18cd05c` |

## Residual scope and limitations

Still outstanding before any Task 5 delivery claim:

- Production wiring and the `sync-queue` Cargo feature/build manifests.
- Stage 1 typed configuration, including the 41 Binder rows, the eight original
  defaults and `perFunctionMinSamples` positive validation.
- The 500 ms owned and joined maintenance task. This assignment deliberately
  adds no maintenance task; `maintain` is exercised directly by tests.
- Stage 3 admission, direct-origin queued retries under disabled sync (required,
  not optional), deadlines, expiry/replay semantics and real HTTP tests.
- Stage 4 metrics, private hot switching and sync OpenAPI composition.
- RSS, throughput, steady-state allocation and process-level measurements.
- Java whole-server HTTP/Spring parity. The only Java evidence used here is the
  two recorded component oracles and the source inspection of the pinned class.

Neither Task 5 nor M3 is closed by this increment. The next assignment should
begin only after independent review of this component.

## Independent acceptance

Codex accepted this test-only component after source review and independent
verification on 2026-12-03. The counts and hashes above describe DeepSeek's
handoff before the two independent tests were added. Final evidence is in
[m3-sync-estimator-verification.json](m3-sync-estimator-verification.json) and
[the root review](../reviews/2026-12-03-sync-estimator-root-review.md). The sync
gateway, feature integration and process-level acceptance remain outstanding.
