# HTTP pool maintenance and inactive disposal — Slice 2c

Date: 2026-12-02. **Independently accepted after the FIFO correction below. Private `#[cfg(test)]` policy support, not production
dispatch.** Accepted pool/TLS/expiry baseline `0c25687`; current tree includes
D13 function-default work at `2e94c5d`, which this slice did not modify.
Java reference `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

This slice adds the remaining private maintenance mechanics: caller-owned
background scheduling, idle eviction with a one-shot driver poll, and
address-grouped inactive-pool disposal. It does not add production dispatch,
function-reference lifecycle tracking, metrics, public configuration or SDK
changes.

## Ownership and scheduling

- `HttpPool::new` remains synchronous and usable outside a Tokio runtime. It
  creates a `watch::Sender<bool>` but does not spawn any worker.
- `maintenance(policy)` subscribes internally to the pool shutdown signal and
  returns a caller-owned `Future + Send + 'static`; the caller may poll it
  directly or own its `JoinHandle`.
- The maintenance future captures only `Weak<HttpPool>` and the shutdown
  receiver across timer sleeps. It upgrades the weak reference only for one
  synchronous scan and drops it before the next sleep. There is no Arc cycle,
  no hidden worker in `new`, no per-connection driver task and no strong pool
  reference across sleeps.
- `close()` calls `watch::Sender::send_replace(true)` and then closes
  destinations. Dropping the last pool drops the sender. Either wakes a
  running maintenance future. A maintenance future constructed after close
  sees the true value and returns immediately.
- Eviction and inactive scans have independent fixed-delay schedules, default
  5 s each. The first run is after the interval; the next deadline for that
  schedule is set after its scan finishes. There is no immediate first tick or
  500 ms approximation. Zero eviction or inactive-scan intervals are rejected
  with `PoolError::InvalidMaintenanceInterval`; inactivity is a threshold, not
  a schedule.
- One `tokio::select!` selects the two sleeps and shutdown.

## Eviction

- Eviction reuses the accepted timestamp expiry and additionally polls every
  idle owned driver once with a no-op waker. Borrowed drivers remain owned by
  their callers and are never polled by maintenance.
- Idle entries removed for scanning are counted in `scanning`, so physical
  accounting stays charged until the IO is returned to idle or destroyed.
- Polling and IO destruction happen outside the destination mutex. Healthy
  entries are reinserted in their prior FIFO order; closed or newly expired
  entries move to `closing`, are dropped outside the lock, and only then lower
  `closing`.
- Pending waiters are granted after healthy entries are reinserted, so a
  pending caller can receive a healthy idle entry. `take_grants_locked` now
  grants idle entries even at the physical cap (active+idle is unchanged) and
  only falls back to a connect permit when no idle exists and capacity is free.
- A controlled state test models a scan-held healthy idle entry with a queued
  waiter at cap one and verifies it receives the entry, not a fresh permit.
- No request is replayed. Periodic FIN observation is not equivalent to
  continuously driven Reactor Netty IO; a FIN may be observed at the next scan
  rather than immediately.

## Inactive disposal

- Empty means `physical == 0` (active + idle + connecting + closing +
  scanning) **and** `pending == 0`.
- `empty_since` starts on the first empty inactive scan, remains unchanged on
  later empty scans, and resets only on a nonempty scan. `elapsed >= inactivity`
  selects the address. Activity that starts and ends entirely between scans is
  unobserved, matching the Java source behavior; no last-activity timestamp is
  substituted.
- Selecting one empty protocol pool retires every scheme pool in the snapshot
  at the same host+port, including a pool with borrowed IO. Different ports are
  isolated.
- Removal happens under the destination-map lock only for snapshot entries
  whose current Arc is still pointer-identical to the snapshot Arc. A
  replacement inserted at the same key survives. Idle destruction and pending
  failure happen after the map lock is released.
- Borrowed active leases retain their old pool and transport until release or
  drop. Old leases/permits release capacity into their own retired pool, never
  into a replacement. Visible map counters do not include retired borrowed
  physical IO.

## Controlled RED

The maintenance, eviction and inactive-scan entry points were temporarily
disabled after the new tests were in place, producing:

```text
cargo test -p nanofaas-control-plane --lib http_pool --locked --offline
35 passed; 6 failed; 1 ignored
```

The six intended failures were:

- first eviction did not run at its interval;
- inactive disposal did not occur;
- nonempty-scan reset was not exercised;
- between-scan activity was not handled;
- address grouping did not retire schemes;
- eviction did not observe the idle peer FIN.

This is a controlled negative verification, not a preserved pre-implementation
log; implementation and test scaffolding were developed together in this
shared tree.

## GREEN

```text
cargo test -p nanofaas-control-plane --lib http_pool --locked --offline
41 passed, 0 failed, 1 ignored

cargo test -p nanofaas-control-plane --lib --locked --offline
236 passed, 0 failed, 1 ignored

cargo clippy --workspace --all-targets --locked --offline -- -D warnings
passed

cargo fmt --all -- --check
passed
```

The library count includes D13/function-default and root-owned tests present in
the shared tree. `Cargo.lock` and `Cargo.toml` are unchanged by this slice; the
test-only Tokio `test-util` feature was already present from Slice 2b.

## Tests and witnesses

- `maintenance_construction_is_synchronous_and_rejects_zero_intervals` builds
  the future outside a Tokio runtime and rejects zero schedule intervals.
- `maintenance_first_scan_waits_interval_and_cadences_are_independent` uses
  paused Tokio time and actual sockets to prove no immediate tick, a 100 ms
  eviction, and an independent 200 ms inactive cadence.
- `inactive_empty_clock_starts_at_first_empty_scan` proves disposal is counted
  from the first empty scan, not the resource-drop instant.
- `nonempty_scan_resets_empty_since` proves a nonempty scan resets the sentinel.
- `unseen_between_scan_activity_does_not_reset_empty_since` proves a
  between-scan burst is unobserved.
- `inactive_address_grouping_retires_all_schemes_and_borrowed_lease_survives`
  uses a real HTTP fixture plus a synthetic HTTPS map key at the same host+port,
  a different-port real fixture, a borrowed lease, and a pending caller. It
  verifies grouping, pending failure, borrowed transport survival, and
  replacement independence. It does not claim a dual-protocol server.
- `snapshot_removal_preserves_replacement_arc_identity` verifies pointer
  identity protects a replacement.
- `eviction_scan_observes_idle_peer_fin` closes a real socket only after the
  entry is idle, then verifies one eviction pass observes the FIN and drops the
  entry.
- `eviction_scan_keeps_healthy_idle_reusable` verifies the one-shot poll does
  not break reuse.
- `healthy_idle_at_physical_cap_is_granted_to_pending` models the scan
  interleaving at cap.
- `maintenance_close_and_pool_drop_terminate_without_self_retention` joins
  task handles after close, after post-close construction, and after dropping
  the last pool.

## Limitations and next work

- No production dispatch, function-reference lifecycle map, metrics, public
  keys or SDK/Java changes are delivered.
- Eviction/inactive scans are synchronous and maintenance scheduling is
  caller-owned. Production composition with the AppState retention task is
  still pending.
- FIN observation is periodic, not continuously driven Netty IO. The tests use
  controlled paused time for schedules and a real-time FIN delivery witness.
- The synthetic HTTPS key demonstrates address grouping only; it is not a live
  dual-protocol endpoint.
- No TLS harness, SDK/CLI, RSS or binary-size claim is made for this
  private-only slice.

**Next:** production dispatch integration, registry/catalog references, metrics
and canonical pool configuration. Private Slice 2 is accepted; M2 remains open.

## Independent review and correction

Codex reproduced an actual concurrency defect with three real sockets. While
an old idle connection was outside the mutex for scanning, another active
connection was returned. The next request took that newer connection first:

```text
[["/expired"], ["/oldest"], ["/younger", "/after-scan"]]
test result: FAILED. 0 passed; 1 failed
```

The failure was first reproduced in an isolated copy, then again against the
agent's final source in the main repository. The correction prevents overlapping
scans of one destination, queues acquisitions and defers grants while a batch
is being inspected, and restores healthy scanned entries ahead of concurrent
releases. The same test then passes and sends `/after-scan` on `/oldest`'s socket.
The inspected entries remain charged as both allocated and idle until they are
returned or moved to closing; IO destruction precedes capacity release.

The retirement test now opens a real replacement connection while the old
borrowed connection still lives. It checks the old destination's accounting
directly and verifies that releasing it leaves the replacement's physical
count at one. Thus zero from a removed map entry is not used as evidence that
old IO drained. Same-address HTTPS grouping still uses a synthetic map key.

The maintenance factory now subscribes internally to the pool's watch sender;
callers cannot accidentally pass an unrelated receiver. Construction remains
runtime-free and the returned future retains only a weak pool reference across
sleep. Empty timestamp initialization uses the same first-scan/else-if shape
as Java. No production transport, configuration, Cargo dependency or SDK changed.

Final independent checks:

- Focused pool tests: **42 passed, 0 failed, 1 ignored** (separate TLS harness probe).
- Library: **237 passed, 0 failed, 1 ignored**, including the live-process TLS
  cancellation witness and earlier upload/expiry regressions.
- Clippy all workspace targets with `-D warnings`, fmt check and contract
  inventory: pass (40 contracts, 15 M2 scenarios, 72 historical keys).
- All **262 SDK hashes unchanged**.

The initial negative run above was controlled after implementation, not a
pre-implementation TDD run. The independent FIFO regression has actual
failure-before-fix evidence. No full workspace/production SDK/TLS harness or
footprint run was repeated for this test-only slice. Source hashes are in the
[verification record](http-pool-maintenance-verification.json).
