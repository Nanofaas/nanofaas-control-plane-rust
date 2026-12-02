# Outbound pool Slice 3b lifecycle and aggregate gauges

Date: 2026-12-02. Baseline `e1aae4b`; accepted transport `53ab66a`; Java
reference `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. D14 endpoint-reference
parsing is approved and implemented. This document records the production
lifecycle/metrics delivery and its local verification. It does not claim M2
completion, Slice 4 configuration or a new footprint measurement.

## Implemented

### Function-to-address references

- `HttpPool` now keeps a bounded name map of normalized HTTP/HTTPS reference
  addresses. It is keyed by function name and stores host plus effective port.
- References reuse the existing `Endpoint` parser, so HTTP/HTTPS host
  normalization, effective default ports, IPv6, IDN and textual-IP
  normalization match the transport acquisition key. Scheme is ignored for
  reference grouping, while acquisition pools remain scheme-specific.
- Execution mode does not filter a reference: a LOCAL function carrying an
  HTTP/HTTPS endpoint holds its address reference. Non-HTTP schemes and
  unparseable endpoints hold no reference and do not change registration or
  LOCAL behavior.
- Re-registration and same-address PATCH are idempotent because the map is keyed
  by name. A changed or removed reference retires its previous address only
  when no remaining function references that host/port.
- Reference registration never creates a destination pool or connection.

### Retirement

- Last-reference retirement removes every CURRENT scheme-specific destination
  entry at that host/port under the destination-map lock.
- Idle IO is destroyed and pending acquisitions are failed after the reference
  and destination-map locks are released.
- Borrowed old leases remain bound to the retired destination and close when
  released. A replacement can allocate a new destination and connection while
  old borrowed IO is still alive. No global physical-cap claim is made.
- Existing maintenance scan FIFO, expiry, inactive disposal and Arc-identity
  replacement checks are unchanged.

### Mutation wiring and ordering

- Volatile register/update/remove apply pool reference effects while holding the
  registry mutex. The pool-only call chain takes no invocation or registry lock,
  so mutation order is coherent with the registry. Retry retirement remains
  outside the registry lock because it takes invocation.inner -> registry.
- Startup applies references only for restored AVAILABLE specs. Unavailable
  recovery records do not register references.
- Durable accepted mutations apply pool effects inside the owned serial
  transaction, after the durable and visible commit. A cancelled caller cannot
  skip them; failed, rejected, uncertain and no-op mutations do not apply
  unintended retirement. Generation-fenced retry retirement and catalog
  fail-closed behavior are preserved.
- Java registration/removal listeners run before the durable commit with
  rollback. The accepted Rust architecture intentionally applies pool effects
  only after the accepted commit; this delivery does not claim identical
  callback timing.
- Lock order remains invocation.inner -> registry. Volatile mutations may hold
  registry -> pool references -> destination map because the complete pool-only
  call chain takes neither invocation nor registry locks. `retire_function`
  still runs outside the registry lock. Durable pool effects run after the
  visible/durable commit under the coordinator's serial mutex.

### Aggregate gauges

The existing management route exports five gauges in both `basic` and `soak`
profiles from one explicit snapshot:

- `nanofaas_http_pool_destinations` — current destination-map population.
- `nanofaas_http_pool_connections` — allocated physical ownership, including
  connecting, closing and scan-owned entries.
- `nanofaas_http_pool_active_connections` — actual acquired leases, not
  allocated minus idle.
- `nanofaas_http_pool_idle_connections` — idle entries, including the owned idle
  scan.
- `nanofaas_http_pool_pending_acquisitions` — actual pending queue count.

The sums cover the CURRENT destination map only. Retired entries disappear even
while an old borrowed lease still owns IO. These are not a global physical or
RSS bound.

## Implementer verification before root review

All Cargo checks used locked/offline Cargo and the inherited local environment:
`CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`,
`CARGO_INCREMENTAL=0`.

Reviewed lifecycle tests:

```text
cargo test -p nanofaas-control-plane --test http_pool_lifecycle --locked --offline -- --test-threads=1
9 passed; 0 failed; 0 ignored

cargo test -p nanofaas-control-plane --lib http_pool_lifecycle --locked --offline -- --test-threads=1
3 passed; 0 failed; 0 ignored; 240 filtered out
```

Library and workspace:

```text
cargo test -p nanofaas-control-plane --lib --locked --offline
242 passed; 0 failed; 1 ignored

cargo test --workspace --locked --offline
579 passed; 0 failed; 3 ignored
```

The ignored cases are the two opt-in CLI tests and the environment-driven private
TLS probe.

Clippy and formatting:

```text
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
passed

cargo fmt --all -- --check
passed
```

Core was built before the metadata feature binary:

```text
cargo build -p nanofaas-control-plane --locked --offline
passed
```

Real local production checks:

```text
python3 scripts/check_https_local.py --binary target/debug/nanofaas-control-plane
3 cases: trusted 200, untrusted 502, wrong-host 502

python3 scripts/check_pool_dispatch_deadlines_local.py --binary target/debug/nanofaas-control-plane
2 passed; core debug artifact SHA-256
395c20b938ff40a18bee8035a8d2c9fb24b417c288891e609901938f1911cb54
```

- Stalled TLS handshake: 502 `EXTERNAL_ERROR`, 10270 ms, accepted 1, active 0,
  peer EOF 1 while the server stayed alive.
- 200 ms function deadline: 504 `EXTERNAL_TIMEOUT` with the configured timeout
  text, 267 ms, accepted 1, active 0, peer EOF 1 while the server stayed alive.

Unchanged SDK and CLI checks:

```text
python3 -I scripts/check_sdk_rust_local.py --server-binary target/debug/nanofaas-control-plane --function-binary target/sdk-probe/debug/nanofaas-sdk-compatibility-probe
3 cases: 200/404/500, terminal success

python3 scripts/check_sdk_python_local.py --server-binary target/debug/nanofaas-control-plane --python .local/sdk-python-probe/.venv/bin/python --sdk-root ../nanofaas/sdks/python --callbacks --retries --idempotency
3 cases: two physical dispatches, callback 204 on attempt 2, keyed replay without another dispatch

cargo test -p nanofaas-cli --locked --offline real_ -- --ignored
2 passed; 0 failed
```

Metadata/OpenAPI targeted tests, after the core build:

```text
cargo test -p nanofaas-control-plane --features build-metadata --test build_metadata --test openapi_routes --locked --offline
4 passed; 0 failed
```

Contract inventory and SDK integrity:

```text
python3 -I scripts/check_contract_inventory.py --source ../nanofaas
verified 40 contract case(s), 15 M2 scenario(s), 72 configuration key(s)

python3 -I .local/check_sdk_hashes.py .local/sdk-before.json ../nanofaas
checked=262 changed=0 missing=0
```

No SDK or Java source was edited. No image was published, nothing was deployed
and the implementer made no commit or push. All application tests were local.

## Remaining boundaries

- Slice 4 canonical HTTP pool keys remain unsupported. The eight keys are not
  added by this delivery.
- The five gauges describe the current destination map, not all physical IO or
  process memory.
- The root-measured clean `53ab66a` release 7.05 MiB and smoke 5.28 MiB peak are
  not attributed to this Slice 3b change without a release measurement. No new release-size or RSS
  claim is made.
- M2 remains open; no module/provider/queue work, API waiter change,
  registration-validation change, D13 function-default change or SDK change is
  included.

## Independent acceptance

Codex reviewed the reference-map ordering, lock order, durable accepted-commit
path and gauge ownership. Removal now delegates to the same reference-update
path, avoiding a second implementation of last-reference retirement. A new
private regression checks retirement of both HTTP/HTTPS destinations, changed
address references, missing-name removal preserving a replacement, and an
invalid replacement endpoint releasing the prior reference. It uses empty
destinations; the nine integration cases separately verify real sockets.

Final independent checks: **580 workspace tests passed, zero failed, three
ignored**, clippy all targets, fmt and inventory passed. The local process
catalog harness verified sixteen concurrent acknowledged registrations across
abrupt restart, failed-save preservation, no-op behavior, deletion restart and
unavailable recovery metadata. All **262 SDK hashes remain unchanged**.
The implementer's local HTTPS/TLS-deadline/SDK outputs were inspected; their
results above precede the root's removal-path simplification and extra test.
They were not rerun by root for this slice.

Slice 3b is accepted. [Source and evidence hashes](http-pool-lifecycle-verification.json)
identify the tested files and distinguish independent checks from implementer
checks. No new size/RSS claim or completion of M2 follows from this acceptance.
