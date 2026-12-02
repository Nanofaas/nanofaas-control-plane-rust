# Outbound pool Slice 3b lifecycle/metrics — test-only RED

Date: 2026-12-02. Accepted baseline `53ab66a`; Java reference
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. This is a tests-only delivery.
Registry/catalog address references, retirement integration and aggregate
gauges are intentionally not implemented. The only production-file change is a
`#[cfg(test)]` module declaration in `state.rs` that includes the durable
regression support file; there is no public testing interface, config field,
route or production scaffold.

## Tests added

`crates/control-plane/tests/http_pool_lifecycle.rs` — 7 real loopback
integration tests:

1. Two functions at one host/port share a socket. Deleting one retains the idle
   connection; deleting the last closes it while the fixture remains alive. A
   replacement opens a new socket.
2. A supported-field `timeoutMs` PATCH and a no-op PATCH neither retire the pool
   nor double-count the address reference. The last DELETE retires it.
3. A LOCAL function carrying an HTTPS endpoint at the same explicit host/port
   as an EXTERNAL HTTP function retains the address reference. Deleting the
   EXTERNAL function alone keeps the HTTP pool; deleting LOCAL last retires both
   protocol pools. This observes only the HTTP socket; it does not claim a
   dual-protocol server.
4. Retirement with one held borrowed lease and one pending acquisition: deleting
   the first of two references does not retire; deleting the last fails the old
   pending caller with 502 `EXTERNAL_ERROR` and no late upstream request. The
   borrowed request still finishes after release, and a replacement opens its
   own cap-one connection while the retired socket is alive. Old-socket EOF is
   observed after release.
5. A real restored catalog with one available EXTERNAL record and one
   unavailable DEPLOYMENT record at the same host/port. Startup creates no
   destination connection. A later function at the same address reuses the
   warmed socket; deleting that later function retains the address because the
   restored available spec owns a reference. Deleting the available spec closes
   the idle socket, proving the unavailable record did not reserve the address.
6. Five aggregate gauges in both `basic` and `soak` profiles, through the
   existing management `/actuator/prometheus` route:
   - zero at startup;
   - held: destinations 1, connections 1, active 1, idle 0, pending 0;
   - pending: destinations 1, connections 1, active 1, idle 0, pending 1;
   - idle: destinations 1, connections 1, active 0, idle 1, pending 0;
   - retired: all five zero;
   - retired while an old borrowed lease is still held: all five zero, while the
     upstream still holds the request.
7. A stalled TLS handshake after TCP accept exposes destinations 1, connections
   1, active 0, idle 0, pending 0. This distinguishes allocated (including a
   connecting reservation) from acquired; it is not allocated-minus-idle.

`crates/control-plane/tests/support/http_pool_lifecycle_review.rs` — included
privately under `cfg(test)` from `state`, using the existing owned-mutation pause
and fault hooks:

8. An accepted durable DELETE still retires its destination after commit when
   the caller future is aborted. The owned save is paused, the caller aborted,
   the pause released and the catalog join awaited; the warmed socket must then
   reach peer EOF while the fixture is alive.
9. A failed pre-rename durable DELETE save leaves the destination reusable. The
   function remains present and a second invocation reuses the same socket.
10. A supported durable PATCH and a no-op durable PATCH keep the warmed socket;
    the no-op must not double-count the address reference, and the last durable
    DELETE must retire the destination.

The pending-retirement assertion pins only the platform failure status/code
(502 `EXTERNAL_ERROR`), which follows Java `ExternalDispatcher` for a
non-timeout/non-refusal cause. The exact shutdown exception message is not
asserted because the accepted evidence pins `PoolShutdownException` but not its
text. Caller wait is explicit (`X-Timeout-Ms: 15000`); pending acquisition
timeout is 5000 ms and function timeout is 1000–3000 ms, so the tests do not rely
on a caller-timeout grace or a waiter race.

## Actual RED run

Command:

```text
cargo test -p nanofaas-control-plane --test http_pool_lifecycle --locked --offline -- --test-threads=1
```

Result:

```text
0 passed; 7 failed; 0 ignored
```

First observed failures:

- `connecting_reservation_counts_as_allocated_not_acquired`:
  `missing metric nanofaas_http_pool_destinations`.
- `pool_aggregate_gauges_cover_lifecycle_in_both_profiles`:
  `missing metric nanofaas_http_pool_destinations`.
- `shared_address_survives_one_delete_and_last_delete_closes_idle_socket`:
  `deleting the last reference must close the idle upstream socket while the fixture is alive`.
- `supported_and_noop_patches_keep_reference_and_last_delete_retires`:
  `the last DELETE must retire the destination after the supported/no-op PATCHes`.
- `local_https_endpoint_retains_http_address_reference`:
  `deleting LOCAL last must retire every protocol pool at the shared host/port`.
- `retirement_fails_old_pending_and_keeps_borrowed_request_alive`:
  `retiring the destination must fail the old pending caller promptly`.
- `restored_available_reference_retires_but_unavailable_does_not_reserve`:
  `the unavailable restored record must not reserve the shared address reference`.

Command:

```text
cargo test -p nanofaas-control-plane --lib http_pool_lifecycle --locked --offline -- --test-threads=1
```

Result:

```text
1 passed; 2 failed; 0 ignored; 240 filtered out
```

- `canceled_accepted_durable_delete_still_retires_destination`:
  `timed out waiting for retired durable idle socket`.
- `durable_supported_and_noop_patches_keep_reference_and_last_delete_retires`:
  `timed out waiting for retired durable socket after supported and no-op PATCHes`.
- `failed_durable_delete_save_leaves_destination_reusable`: passed, preserving
  the requirement that a failed save must not retire the pool.

## Preservation checks

All commands used the inherited local toolchain with locked/offline Cargo and
`CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`,
`CARGO_INCREMENTAL=0`.

- `cargo test -p nanofaas-control-plane --test http_pool_transport ...`:
  **8 passed, 0 failed**.
- `cargo test -p nanofaas-control-plane --lib http_pool::tests ...`:
  **39 passed, 0 failed, 1 ignored** (the existing environment-dependent TLS
  probe).
- `cargo test -p nanofaas-control-plane --lib http_pool_root_review ...`:
  **3 passed, 0 failed**.
- `cargo clippy -p nanofaas-control-plane --all-targets --locked --offline -- -D warnings`:
  passed.
- `cargo fmt --all -- --check`: passed.

No full workspace, SDK, CLI, TLS harness or contract inventory run was made;
this delivery stops at actual RED for root review. No SDK/Java/config/default
changes, no commit, push, deploy or VM. All application tests are local.

## Boundaries for the implementation review

- The gauges must be exposed by the existing management route in both profiles;
  no new route or public API is expected.
- Address references must be keyed by function name and grouped by host/port,
  while HTTP and HTTPS remain distinct acquisition pools. The LOCAL reference
  case deliberately does not require an HTTPS server.
- Durable post-commit pool effects must execute inside the owned serial
  transaction; a cancelled caller must not skip retirement, and a failed/no-op
  mutation must not retire or double-count.
- `connections` includes connecting reservations; `active` is acquired, not
  `connections - idle`. Retired map entries disappear from the aggregate gauges
  even while an old borrowed lease still owns a socket; the sums are not a
  global physical cap.
- Unavailable restored records must not reserve address references; available
  restored records must.


## Independent test review before implementation

Codex corrected the connecting fixture: TLS is now sent to a raw TCP peer that
observes a handshake record and withholds its answer, rather than an HTTP
`read_line` parser that could reject binary TLS bytes. The function timeout is
5000 ms, separate from the metric observation budget. Retirement waits for the
actual pending gauge before deleting references, replacing a 50 ms scheduling
assumption; the held request gets a10000 ms function budget. The borrowed metric
scenario waits for the upstream request itself before deletion, since an acquired
lease is counted before its HTTP bytes arrive.

Two additional production tests cover approved D14: a LOCAL endpoint containing
`127.000.000.001` retains the normalized HTTP address; a LOCAL FTP endpoint does
not hold that reference, while registration and LOCAL identity execution remain
unchanged. This is the explicitly approved deviation, not exact Java URI parity.

Root reran the corrected source before any lifecycle/metrics implementation:

```text
cargo test -p nanofaas-control-plane --test http_pool_lifecycle --locked --offline -- --test-threads=1
0 passed; 9 failed; 0 ignored
cargo test -p nanofaas-control-plane --lib http_pool_lifecycle --locked --offline -- --test-threads=1
1 passed; 2 failed; 0 ignored
```

The pending-retirement test now first fails on the missing gauge, before deletion;
the other retirement tests independently fail on absent peer EOF after the last
DELETE. The two D14 tests also fail at last-reference retirement. These failures
do not prove that the absent implementation miscounts an unavailable or FTP
reference: no registry references are wired at all yet. The raw-TCP test reaches
its handshake observation and then fails on the missing metric. Later assertions,
including the second metrics profile, are acceptance requirements, not RED-run
success evidence.

The502 pending-retirement mapping is retained after source review:
reactor-pool1.3.0 `SimpleDequePool.disposeLater` fails queued borrowers with
`PoolShutdownException`, whose superclass is plain RuntimeException. The pinned
ExternalDispatcher classifies neither that exception as TimeoutException nor as
RejectedExecutionException, leaving502 EXTERNAL_ERROR. This is source verification,
not execution of the full Java dispatch chain; no exact exception text is required.
