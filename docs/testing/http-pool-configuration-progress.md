# Outbound HTTP pool Slice 4 — canonical configuration

Date: 2026-12-02. Accepted baseline: `3949e08` (Slice 3b independently
accepted). Java reference: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

Status: implementation and local verification complete for the eight remaining
canonical HTTP pool inputs. The current canonical mapping is **39 keys**: the
31 keys accepted through Task 5b3d plus these eight. This closes pool
configuration only; M2, aggregate byte budgets and the full port remain open.
No footprint claim is made.

## Scope and mapping

| Canonical property | Environment | Effective Rust field | Java normalization |
|---|---|---|---|
| `nanofaas.http-client.connect-timeout-ms` | `NANOFAAS_HTTPCLIENT_CONNECTTIMEOUTMS` | `http_pool_connect_timeout_ms` | nullable `Integer`; empty/null -> `5000`; nonpositive -> `5000`; positive exact |
| `nanofaas.http-client.max-connections` | `NANOFAAS_HTTPCLIENT_MAXCONNECTIONS` | `http_pool_max_connections` | nullable `Integer`; empty/null -> `500`; nonpositive -> `500`; positive exact |
| `nanofaas.http-client.pending-acquire-max-count` | `NANOFAAS_HTTPCLIENT_PENDINGACQUIREMAXCOUNT` | `http_pool_pending_acquire_max_count` | nullable `Integer`; empty/null or nonpositive derives `2 x normalized max-connections` with signed `int` wrapping; an explicit positive value bypasses the derivation |
| `nanofaas.http-client.pending-acquire-timeout-ms` | `NANOFAAS_HTTPCLIENT_PENDINGACQUIRETIMEOUTMS` | `http_pool_pending_acquire_timeout_ms` | nullable `Integer`; empty/null -> `45000`; nonpositive -> `45000` |
| `nanofaas.http-client.max-life-time-ms` | `NANOFAAS_HTTPCLIENT_MAXLIFETIMEMS` | `http_pool_max_life_time_ms` | nullable `Integer`; empty/null/negative -> `0` (disabled); zero stays `0`; positive exact |
| `nanofaas.http-client.eviction-interval-ms` | `NANOFAAS_HTTPCLIENT_EVICTIONINTERVALMS` | `http_pool_eviction_interval_ms` | nullable `Integer`; empty/null -> `5000`; nonpositive -> `5000` |
| `nanofaas.http-client.inactive-pool-dispose-interval-ms` | `NANOFAAS_HTTPCLIENT_INACTIVEPOOLDISPOSEINTERVALMS` | `http_pool_inactive_scan_interval_ms` | nullable `Integer`; empty/null -> `5000`; nonpositive -> `5000` |
| `nanofaas.http-client.pool-inactivity-ms` | `NANOFAAS_HTTPCLIENT_POOLINACTIVITYMS` | `http_pool_inactivity_ms` | nullable `Integer`; empty/null -> `30000`; nonpositive -> `30000` |

The two previously supported HTTP keys remain unchanged:
`max-in-memory-size-mb` (nonpositive -> 16 MiB) and `max-idle-time-ms`
(nonpositive -> 30000 ms). All ten use the shared Spring integer conversion:
empty converts to null, whitespace-only is malformed, Java whitespace is removed
inside the value, hexadecimal/`#` forms are accepted, and the result must fit a
signed 32-bit `int`.

The canonical CLI forms `--<property>=value` and `--<property> value` are
accepted. Precedence remains command line (last occurrence wins) > environment >
defaults; a malformed lower-priority environment value is never parsed when the
CLI set the same property. The existing strict Rust flags are unchanged.

## Derived pending capacity and signed overflow

Java's constructor is:

```java
maxConnections = positiveOr(maxConnections, 500);
pendingAcquireMaxCount = positiveOr(pendingAcquireMaxCount, maxConnections * 2);
```

The multiplication is a signed Java `int` operation. The published
[82-case Binder oracle](../../tools/java-oracles/http-pool-properties-results.tsv)
records:

- `max-connections=1073741823` -> pending `2147483646` (valid);
- `max-connections=1073741824` -> pending `-2147483648` (wrapped);
- `max-connections=2147483647` -> pending `-2` (wrapped);
- an explicit positive pending such as `1` bypasses the wrapped fallback.

The Rust startup layer normalizes the physical cap first, derives the fallback
with `wrapping_mul(2)`, and fails startup when the derived value is not positive.
The error names `nanofaas.http-client.pending-acquire-max-count` and reports the
overflow. No capacity is allocated from the configured number, and no arbitrary
extra maximum is imposed. A valid large pending value is only a bound.

The startup tests replay every row of the published oracle. Rows whose Java
properties object contains a negative derived pending are treated as startup
failures because the Reactor builder rejects that negative queue size (the
oracle's provenance records the builder rejection as separately source-verified).

## Runtime effects

- **Connect timeout**: `PoolConfig::connect_timeout` is passed to the sequential
  single-address TCP loop. Each address receives the full configured deadline;
  the budget is not divided across addresses. DNS resolution stays outside each
  TCP timer and TLS keeps its separate fixed 10 s handshake deadline. A test-only
  connector seam proves the per-address deadline with paused time; production
  still calls `TcpStream::connect`.
- **Pending acquisition timeout**: `PoolConfig::acquire_timeout` uses the
  configured value. A real process-level test saturates a one-slot pool and
  observes the second dispatch return 504 `EXTERNAL_TIMEOUT` after the configured
  100 ms, without sending another upstream request.
- **Idle and lifetime**: `PoolPolicy` receives `max-idle-time-ms` and
  `max-life-time-ms`. A real process-level test shows an expired lifetime forces
  a second accepted connection instead of reusing the idle socket.
- **Maintenance**: `AppState::start_background` builds `MaintenancePolicy` from
  the configured eviction interval, inactive scan interval and inactivity, rather
  than `MaintenancePolicy::default()`. A real process-level test with 100 ms
  timers observes the idle gauge fall to zero and the destination gauge retire to
  zero.
- **Inbound independence**: `--max-api-connections` remains the inbound API
  socket limit (default 1024, management 8 separate slots) and is not derived
  from or mapped to the outbound physical cap.

## Test-first evidence

Before implementation, the focused suites failed on the actual code:

- `cargo test -p nanofaas-control-plane --lib startup_input`: 7 new failures
  (`http_pool_*` tests), 24 passed; failures were either the explicit
  "not implemented in this build" diagnostic or a missing serialized field.
- `cargo test -p nanofaas-control-plane --test http_pool_configuration`:
  8 failed, 0 passed; every row was rejected as an unsupported canonical input.
- `cargo test -p nanofaas-control-plane --test api_connection_limit`:
  1 failed, 1 passed; the outbound key was rejected instead of configuring an
  independent pool limit.

## Implementer verification (actual local runs)

```text
cargo test -p nanofaas-control-plane --lib startup_input --locked --offline
31 passed; 0 failed

cargo test -p nanofaas-control-plane --lib http_pool --locked --offline
56 passed; 0 failed; 1 ignored (environment-driven TLS probe)

cargo test -p nanofaas-control-plane --test http_pool_configuration --locked --offline
8 passed; 0 failed

cargo test -p nanofaas-control-plane --test api_connection_limit --locked --offline
2 passed; 0 failed

cargo test --workspace --locked --offline
597 passed; 0 failed (59 suites; ignored cases remain opt-in)
```

The `http_pool_configuration` suite includes the 82-row Java Binder oracle replay,
canonical/environment/CLI precedence, malformed shadowed environment, empty,
zero, negative, signed `int` boundaries, derived overflow, explicit-pending
bypass, dump values, and three real localhost policy tests (pending timeout,
maximum lifetime, eviction plus inactive disposal).

Clippy, formatting, inventory and the unchanged-SDK matrix:

```text
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
passed

cargo fmt --all -- --check
passed

python3 -I scripts/check_contract_inventory.py --source ../nanofaas
verified 40 contract case(s), 15 M2 scenario(s), 72 configuration key(s)
```

The frozen 72-key `rustM1` inventory remains historical M1 state; it is not
rewritten to claim current coverage. The current canonical count is 39.

Core was built before the feature/probe variants:

```text
cargo build -p nanofaas-control-plane --locked --offline
passed; core debug SHA-256 46bb47b116d14ac3cb1e4a92d5f327020fcfd0a8c261073d05052d4768f9a4ad
```

Real local production checks against that binary:

```text
python3 scripts/check_https_local.py --binary target/debug/nanofaas-control-plane
trusted 200, untrusted 502, wrong-host 502

python3 scripts/check_pool_dispatch_deadlines_local.py --binary target/debug/nanofaas-control-plane
2 passed
```

- Stalled TLS handshake: 502 `EXTERNAL_ERROR`, 10278 ms, accepted 1, active 0,
  peer EOF 1, server alive (200). TLS keeps its distinct 10 s deadline.
- 200 ms function deadline: 504 `EXTERNAL_TIMEOUT` with the configured timeout
  text, 277 ms, accepted 1, active 0, peer EOF 1, server alive.

Unchanged SDK probes and opt-in CLI contracts:

```text
python3 -I scripts/check_sdk_rust_local.py --server-binary target/debug/nanofaas-control-plane --function-binary target/sdk-probe/debug/nanofaas-sdk-compatibility-probe
200/404/500, terminal status success

python3 scripts/check_sdk_python_local.py --server-binary target/debug/nanofaas-control-plane --python .local/sdk-python-probe/.venv/bin/python --sdk-root ../nanofaas/sdks/python --callbacks --retries --idempotency
two physical dispatches, callback 204 on attempt 2, keyed replay without another dispatch

cargo test -p nanofaas-cli --locked --offline real_ -- --ignored
2 passed; 0 failed

cargo test -p nanofaas-control-plane --features build-metadata --test build_metadata --test openapi_routes --locked --offline
4 passed; 0 failed

python3 -I .local/check_sdk_hashes.py .local/sdk-before.json ../nanofaas
checked=262 changed=0 missing=0
```

## Limitations

- The connect-timeout effect is proven with a deterministic injected connector
  and paused time, not by assuming that an unroutable address or a backlog stall
  produces a portable TCP timeout. The existing real sequential-address fallback
  test remains.
- Maintenance and lifetime process tests use real localhost sockets and real
  millisecond timers; they demonstrate configured effects, not DNS or TLS
  equivalence with the JVM.
- The configured physical and pending bounds are per destination. Their sums are
  not an aggregate RSS or byte budget; Task 5c2 aggregate budgets remain open.
- No SDK, Java reference, registration validation, API caller timeout,
  retry/refusal policy, endpoint parsing, transport algorithm or module change is
  included. No deployment, image publication, remote application test or VM was
  performed.

## Independent acceptance

Codex reviewed normalization, overflow, input precedence and all policy wiring.
The hex i32 maximum test initially omitted the positive pending override and
contradicted the expected overflow refusal; the implementer corrected that
fixture without relaxing production validation.

Root tightened the process tests after handoff: the maintenance observation
window is two seconds, below the five-second default cadence; actual idle peer
EOF must occur before server shutdown. The held request must reach the fixture.
An explicit 15-second caller budget separates it from the 3-second function
deadline, and configured 100 ms pool acquisition must finish before 750 ms.
No API caller-timeout behavior changed.

Final independent workspace: **597 passed, zero failed, three ignored**.
Clippy all targets, fmt and inventory passed; **262 SDK hashes unchanged**.
An independent process script also compared all **82** published Java Binder
cases using canonical CLI arguments against the final core binary, including
expected startup rejection of derived negative pending capacity (builder
rejection is source-verified, not an executed Java server comparison).

The rebuilt core debug SHA-256 is
`46bb47b116d14ac3cb1e4a92d5f327020fcfd0a8c261073d05052d4768f9a4ad`,
identical to the implementer's local HTTPS/TLS-deadline/SDK probe artifact.
Those actual outputs were inspected; root did not repeat the same integration
probes. Source and local evidence hashes are in the
[verification record](http-pool-configuration-verification.json).

Slice 4 is accepted. Core mapping is 39 canonical properties; no claim that
module/JVM-specific configuration or aggregate memory work is complete.
