# M2 outbound HTTP pool implementation plan

Status: Route B selected by Codex under the user's architecture delegation;
Slices 1 and 2 (HTTP, TLS, expiry, maintenance and inactive disposal) accepted
as private test-only code; Slice 3a production transport accepted after independent
review (567 workspace tests, local SDK/TLS/CLI checks). Registry/catalog lifecycle,
aggregate metrics and canonical configuration remain pending. Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Root review supersedes the proposed spawned-driver/guard-handoff design.
Reference: [architecture and source evidence](../../reviews/2026-12-02-outbound-http-pool-options.md).

## Invariants and ownership decision

Use standard Hyper HTTP/1 with an owned `SendRequest` and pinned `Connection`
in each entry. Poll the driver concurrently with request/response work; retain
both in the idle pool. There is no independent client driver task or asynchronous
abort acknowledgement. Dropping an active entry drops its actual transport.
The [executed diagnostics](../../../tools/probes/http-inline-driver/README.md)
prove basic reuse, cancellation EOF and payload release after an early response.
They do not yet prove a complete pool or TLS.

Do not change existing `ExecutionOwnership` / `ConcurrencySlot` to `Weak` or add
request-ownership transfer channels. During production integration, keep the
existing physical input reference, input charge and concurrency slot around the
owned exchange until its actual transport/body drains. On an early response,
response-body completion does not prove request-upload completion: reuse only
when both are finished; otherwise close before releasing physical ownership.
Idle entries must detect peer closure and validate readiness before reuse.

A caller disconnect or synchronous waiter 408 does not cancel the detached
execution. Function timeout, administrative expiry and shutdown do. Pending
acquisitions must disappear on that cancellation; borrowed connections close
when the owning dispatch is dropped. Standalone pool close need not forcibly
cancel a borrowed lease; production shutdown must coordinate both.

Caps count physical allocation, including connecting, active and idle entries,
per destination. Pending FIFO is separately bounded. Never substitute a request
semaphore, preallocate from huge configuration limits, retain canceled waiters,
or let a retired pool release capacity into its replacement. No mutex is held
across await or a destructor that may lock the same state. No strong Arc cycles.

Acquisition keys include scheme/host/port; lifecycle reference tracking and
retirement group by host/port, matching Java's address-based `disposeWhen`.
Keep this distinction in tests, including HTTP/HTTPS on the same explicit port.
Per-destination caps do not establish an aggregate physical or RSS bound.

## Slice 1 — private HTTP pool foundation

Accepted after [independent review and fixes](../../testing/http-pool-foundation-progress.md):
19 pool tests, 210 library tests, clippy/fmt/inventory and 262 unchanged SDK hashes.

Scope: `#[cfg(test)]` module `http_pool.rs`, its test support and required locked
dev dependencies/features. No production dispatch or configuration changes.
Use `url::Url` for normalized keys and request path/query. Only plain HTTP
transport is implemented here; HTTPS fails explicitly in the private fixture.

Implement owned entries, bounded physical allocation, bounded FIFO pending
acquisition with timeout/cancellation, explicit reusable release, close and
observable counters. Introduce only policies that actually work in this slice;
lifetime/maintenance configuration belongs to Slice 2.

TDD cases against real local sockets:

1. Two sequential responses reuse one accepted socket.
2. A held response at cap 1 leaves the second caller pending; release reuses it.
3. Pending limit 1 rejects a third acquire without another connection.
4. Pending timeout and cancellation remove their queue entries.
5. Grant/receiver-drop races release capacity; new arrivals cannot steal a FIFO turn.
6. Canceling an active exchange closes peer TCP.
7. An early response to an 8 MiB upload releases actual payload ownership before
   returning idle or lowering physical accounting.
8. Closed idle sockets are replaced on the next request.
9. Keys normalize default ports/IDN and separate ports/protocols.
10. Close fails new/pending acquisitions and closes idle entries; active leases
    retain resources until dropped. No ghost background connect remains.

Record the actual failing run before implementation and the passing run after.
Use test-only ownership witnesses; invocation guards are integrated later.

```bash
cargo test -p nanofaas-control-plane --lib http_pool --locked --offline
cargo test -p nanofaas-control-plane --lib --locked --offline
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo fmt --all -- --check
```

Root independently inspects implementation and socket evidence before acceptance.
No SDK/TLS/full runtime rerun is needed while the module remains test-only.

## Slice 2 — TLS and complete pool policies, still private

TLS (2a) accepted after [independent review](../../testing/http-pool-tls-progress.md):
20 focused tests, 211 library tests, five actual local TLS cases, and a live-process
cancellation/peer-EOF witness. Expiry and idle FIFO (2b) are now [independently accepted](../../testing/http-pool-expiry-progress.md):
30 focused pool tests, 223 library tests, 531 workspace tests. Background
maintenance/inactive disposal (2c) is [independently accepted](../../testing/http-pool-maintenance-progress.md):
42 focused tests and 237 library tests after an actual concurrent FIFO regression
and correction. The factory owns its shutdown subscription and returns an owned
future; no hidden worker. Production integration remains next.


Add TLS with the existing platform verifier/trust semantics. Resolve through
Tokio `lookup_host`, then connect each address sequentially with the full TCP
timeout per attempt. Hyper-util's default Happy Eyeballs can create two sockets
inside one reservation, so it cannot establish the physical cap. Do not divide
the timeout by address count. DNS stays outside the TCP timer. Apply a separate 10-second
handshake timeout after TCP connection, using `tokio_rustls::TlsConnector` if
necessary: `HttpsConnector` has no public TLS-only timeout hook. Reuse
`hyper_rustls::MaybeHttpsStream` and its configuration extension rather than
writing an IO enum or TLS implementation. All dependencies are already locked.

Preserve Java's default idle FIFO/LRU selection (ConnectionProvider99/538,
PooledConnectionProvider698-702), independently of pending FIFO.
Implement idle expiry, maximum lifetime (zero disables), background eviction
and inactive-pool disposal. Expired entries must be rejected on acquisition and
release as well as scanned in the background. Lifetime does not abort active
requests. Preserve independent scan cadences and address-based disposal.
Background maintenance must have bounded ownership and a close path.

Tests cover trusted/untrusted/SAN-mismatched certificates, stalled handshake,
shorter outer function deadlines, expiry without premature active interruption,
idle remote closure, disposal, and canceled connect/handshake capacity release.
Use localhost only; no VM or tests on the inference server.

## Slice 3 — production dispatch, lifecycle and metrics

**3a is accepted**; see [verification](../../testing/http-pool-transport-progress.md).
Its actual test-only RED preceded implementation. The review rejected a 50 ms
caller-timeout grace and corrected intentional cancellation handling at shutdown.
**3b is accepted** after separately reviewed failing tests and implementation.
Independent final checks: 580 workspace tests, clippy/fmt/inventory, catalog
process restart and unchanged SDK hashes; see [lifecycle evidence](../../testing/http-pool-lifecycle-progress.md).
Slice 4 is also accepted; full M2 memory/profile acceptance remains open.

Execute in two bounded deliveries. **3a** replaces the transport, couples upload
ownership to the real body, maps pool errors, and stops/joins maintenance and
physical dispatch on shutdown. **3b** integrates registry/catalog address
references and aggregate pool gauges. First request a test-only 3a delivery and
inspect its actual failing run before assigning implementation; controlled
post-implementation disabling is not test-first evidence.

For 3a tests, add only three internal `Config` fields with defaults 500, 1000
and 45000 ms: outbound physical cap, pending cap and pending timeout. They are
programmatic configuration, separate from inbound `max_connections`. The eight
canonical CLI/environment keys stay explicitly unsupported until Slice 4;
no no-op public key is accepted. Remove obsolete 32-idle/128-host fields when
production transport is replaced, not in the test-only delivery.

Only after HTTP and TLS work, replace the production Reqwest path. Keep Reqwest
as a dev dependency if tests need it. Preserve all response decoding, seven
approved charsets, header values, lowercase JSON header names, cold-start data,
Retry-After handling, callback/idempotency and retry contracts.

Map pending refusal to warm 503 `RUNTIME_HANDLER_SATURATED`, acquisition/function
timeout to 504 `EXTERNAL_TIMEOUT`, and TCP/TLS/protocol failures to 502
`EXTERNAL_ERROR`. Timeout text uses the configured function timeout even when
pool acquisition expires earlier. A TLS handshake timeout is normally 502;
an earlier function deadline wins with 504.

Wire registry/catalog lifecycle only after accepted commits, with Java's
host/port reference grouping; dispose all protocol pools for that address when
appropriate. Preserve in-flight old-generation ownership. Export the five Java
pool gauges with their actual meanings; no global-cap claim from their sums.

Regression tests distinguish caller disconnect/408 from function expiry,
callback settlement, cancellation during upload/response, retries, old/new
pool retirement and shutdown. Existing request ownership remains unchanged
unless a concrete failing integration test proves a necessary narrow adjustment.

## Slice 4 — canonical configuration (accepted)

Independent final checks: 597 workspace tests and all 82 Java Binder cases
through the core process, clippy/fmt/inventory and unchanged SDK hashes.
[Evidence](../../testing/http-pool-configuration-progress.md) distinguishes
root checks from inspected implementer integrations.

Expose all eight remaining properties only once their effects are implemented.
Preserve the two already supported idle/body-cap properties. Defaults: connect
5000 ms, physical cap 500, pending cap twice normalized physical cap, acquisition
45000 ms, idle 30000 ms, lifetime 0, eviction 5000 ms, inactive scan 5000 ms,
inactivity 30000 ms. Explicit positive pending cap bypasses fallback arithmetic;
overflow of the fallback fails startup, as Java's builder already does.

Keep inbound `--max-api-connections` independent. Remove obsolete 32-idle/host
and 128-host-rotation implementation settings rather than keeping no-op fields.
Test normalization, precedence, malformed input, boundaries and dump output.
The four FunctionDefaults keys were accepted separately in Task 5b3d under
approved decision D13; they must remain unchanged in this slice.
The [82-case Java Binder oracle](../../../tools/java-oracles/http-pool-properties-provenance.json)
records constructor normalization and derived pending-capacity overflow.

## Slice 5 — integrated acceptance and measurement

Run focused lifecycle/HTTP/pool tests, then locked/offline workspace tests,
clippy, fmt, actual local HTTPS, CLI, unchanged Rust/Python SDK probes,
feature/contract inventory and SDK hashes. Inspect final dependency composition.
Measure a clean release artifact; keep smoke evidence distinct from nominal
footprint acceptance. Report source-inferred Java behavior separately from
executed local integration.

Address ordering remains resolver/platform dependent; source verification is
not a claim of identical DNS timing. Preserve the existing
platform trust store; do not claim JVM trust-store equivalence. No HTTP/2,
proxy, custom parser, SDK edits, deployment or remote application tests.
