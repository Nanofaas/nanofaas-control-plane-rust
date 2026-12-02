# Production outbound pool adapter — Slice 3a progress

Date: 2026-12-02. Baseline `5b590cc`; Java reference
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. This records the implementation
accepted after independent review and verification. It follows the reviewed
test-only RED delivery. It is not a claim that Slice
3b, Slice 4 or M2 is complete.

## Implemented

- `http_pool` is now a production module, not `#[cfg(test)]`. The private pool
  tests and independent root review tests remain test-only.
- Production EXTERNAL dispatch uses the owned HTTP/1 pool instead of Reqwest.
  The lease owns the Hyper `SendRequest` and pinned `Connection` driver inline;
  there is no per-connection driver task.
- The upload-completion witness is coupled to the request body's actual owner.
  `Lease::exchange` takes `Request<Bytes>` and wraps the canonical `Bytes` in a
  tracked `Full<Bytes>` owner without copying the payload. The witness is set
  only when Hyper releases that owner. `release()` returning `UploadUnfinished`
  closes the connection but does not replace a valid function answer.
- Pool configuration is wired from the three programmatic `Config` fields:
  physical cap `500`, pending cap `1000`, pending acquire timeout `45000 ms`.
  The canonical idle timeout is used as `PoolPolicy::max_idle_time`; the
  remaining private policy values use the accepted defaults. Inbound
  `max_connections` remains separate. No canonical CLI/environment key was
  added for the three pool fields.
- Obsolete `http_pool_max_idle_per_host` and `http_pool_max_hosts` fields,
  constants, validation and the Reqwest host-rotation client were removed.
- Reqwest is now a dev dependency for existing fixtures; the production core
  directly depends on the already-locked `hyper` client, `url`,
  `hyper-rustls` and `tokio-rustls`.
- Error mapping:
  - pending cap -> warm 503 `RUNTIME_HANDLER_SATURATED` with the exact pinned
    message and no trailing period;
  - pending acquire timeout -> warm 504 `EXTERNAL_TIMEOUT` using the configured
    function timeout text;
  - TCP/TLS/protocol failures and the 10 s TLS handshake timeout -> 502
    `EXTERNAL_ERROR`;
  - the outer function deadline still wins when it expires first.
- URL behavior is preserved: origin-form path/query, Host including IPv6 and
  default ports, and pinned Reqwest 0.13.5 userinfo semantics (percent-decoded
  UTF-8 username/password, Basic auth, credentials stripped from Host and
  target).
- Existing response decoders are reused unchanged for marked/unmarked results,
  the seven D12 charsets, Latin-1 header values, lowercase D10 header names,
  cold-start metadata and Retry-After clocks. Header receipt wall and monotonic
  timestamps are captured before body collection.
- The bounded response collector now takes a standard `http_body::Body` with
  `Data = Bytes`, checks an exact size hint when present, and keeps the shared
  bounded append helper. Both response-buffer capacity regressions were adapted
  rather than removed.
- Shutdown now closes the pool and its maintenance future, signals each
  execution coordinator to drain its own `JoinSet`, and joins the retained
  coordinator handles. The retention loop is composed with the caller-owned
  pool maintenance future in one background task and exits on a shutdown wake
  when maintenance ends. Listener-error shutdown stops the remaining
  listener before awaiting ownership. No fixed sleep or yield loop is used as
  the drain mechanism.
- The root scan FIFO fix and the private pool behavior were left intact.

## Independent review corrections

Codex rejected the implementation's proposed 50 ms default caller-wait grace.
`api.rs` is unchanged from the accepted baseline: a waiter timeout remains
independent of the dispatch deadline. The new transport tests now supply a
longer explicit `X-Timeout-Ms` when asserting the function timeout, rather than
changing production behavior to resolve a test race.

A new regression reproduced a shutdown error for a task intentionally cancelled
when attached after its record had been drained. The join now observes that
cancellation as expected and continues joining all handles even if another task
panics. Retention and pool maintenance share one owned task; closing the pool
ends maintenance and cancels retention, without a second wake channel.

The URL credentials test compares 13 fixture userinfo values against the locked
Reqwest 0.13.5 request builder, including malformed percent escapes and invalid
UTF-8. Percent decoding and both Base64 call sites reuse the already-locked
`percent-encoding` and `base64` crates instead of duplicate codecs. No dependency
version changed. The new 8 MiB production upload regression checks that an early
answer survives unfinished upload, ownership drains and a second invocation
opens a fresh connection. This fixture does not observe peer EOF; the separate
TLS harness explicitly does, while the API is still serving requests.

## Implementer checks (before root corrections)

Focused reviewed suite, after implementation:

```text
cargo test -p nanofaas-control-plane --test http_pool_transport --locked --offline -- --test-threads=1
7 passed; 0 failed; 0 ignored
```

Library tests, including the private pool and independent root review tests:

```text
cargo test -p nanofaas-control-plane --lib --locked --offline
237 passed; 0 failed; 1 ignored
```

The ignored test is the existing environment-dependent TLS child probe.

Full control-plane test target and workspace:

```text
cargo test -p nanofaas-control-plane --locked --offline
all reported suites ok; exit 0

cargo test --workspace --locked --offline
all reported suites ok; exit 0
```

Clippy and formatting:

```text
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline -- -D warnings
passed

cargo clippy --workspace --all-targets --locked --offline -- -D warnings
passed

cargo fmt --all -- --check
passed
```

Optional metadata/OpenAPI variant:

```text
cargo test -p nanofaas-control-plane --no-default-features --features build-metadata --locked --offline
all reported suites ok; exit 0
```

The core binary was built and exercised before the feature variant. Local
production HTTPS (`scripts/check_https_local.py`) passed trusted 200,
untrusted 502 and wrong-host 502 without an application request on TLS failure.
The independent production deadline/socket-release probe
(`scripts/check_pool_dispatch_deadlines_local.py`) passed both cases against
binary SHA-256
`0c33c4ac69e62c48279092508659672a1393d4ac86409783f38bd815561f9981`:

- stalled TLS handshake -> 502 `EXTERNAL_ERROR`, 10.3 s, one accepted socket,
  zero active sockets and peer EOF while the server remained alive;
- 200 ms function deadline -> 504 `EXTERNAL_TIMEOUT` with the function-timeout
  text, zero active sockets and peer EOF while the server remained alive.

Unchanged SDK probes:

```text
python3 -I scripts/check_sdk_rust_local.py --server-binary target/debug/nanofaas-control-plane --function-binary target/sdk-probe/debug/nanofaas-sdk-compatibility-probe
200/404/500, terminal status success

python3 scripts/check_sdk_python_local.py --server-binary target/debug/nanofaas-control-plane --python .local/sdk-python-probe/.venv/bin/python --sdk-root ../nanofaas/sdks/python --callbacks --retries --idempotency
200/404/500: two physical dispatches, callback 204 on attempt 2,
keyed replay without another dispatch
```

Opt-in CLI contracts:

```text
cargo test -p nanofaas-cli --locked --offline real_ -- --ignored
2 passed; 0 failed
```

Contract inventory:

```text
python3 -I scripts/check_contract_inventory.py --source ../nanofaas
verified 40 contract case(s), 15 M2 scenario(s), 72 configuration key(s)
```

Dependency composition check:

```text
cargo tree -p nanofaas-control-plane --edges normal --locked --offline | grep -c reqwest
0
```

No SDK or Java source was edited. No image was published, nothing was deployed
and no commit or push was made.

## Final independent verification

Codex reran the corrected source with locked/offline Cargo:

- Workspace: **567 passed, 0 failed, 3 ignored**; library subset **239 passed,
  1 ignored**, transport integration **8 passed**. The ignored cases are the
  two opt-in CLI tests and the environment-driven private TLS probe.
- Workspace Clippy with `-D warnings`, formatting and inventory passed;
  inventory remains 40 contracts, 15 M2 scenarios and 72 inventoried keys.
- Opt-in CLI: **2 passed**. Metadata/OpenAPI variant: **4 passed**.
- Real production HTTPS: **3 passed**. Unchanged Rust SDK: **3 passed**.
  Python SDK: **3 passed**, including retry, callback and keyed replay.
- All **262 SDK file hashes unchanged**. Normal production dependencies contain
  no Reqwest or HTTP/2 implementation. CLI/dev dependencies may still use Reqwest.
- Final production TLS deadline probe: **2 passed**, against core debug artifact
  SHA-256 `38458c79cc25ef0da071bc41a4152250f2b0ed41b6e355cf09517968bf27be0b`.
  Stalled handshake returned 502 after 10280 ms; the function deadline configured
  at 200 ms returned 504 after 267 ms (including lazy TLS initialization).
  Both cases observed one accepted socket, peer EOF and zero active sockets
  before server exit, followed by a successful API request.

The preceding frozen Reqwest artifact returned 504 at its 20000 ms function
budget in the same stalled-handshake probe: it lacked the separate 10 s TLS
error path. It did close its socket; no baseline cancellation leak is claimed.
The shutdown regression actually failed before the join fix and passed afterward.
The URL comparison and early-response production tests passed on their first
execution; they are additional verification, not reproduced defects.

Reproduce with the commands above plus:

```sh
python3 scripts/check_pool_dispatch_deadlines_local.py --binary target/debug/nanofaas-control-plane
cargo test -p nanofaas-control-plane --features build-metadata --test build_metadata --test openapi_routes --locked --offline
```

Local test builds used `CARGO_PROFILE_DEV_DEBUG=0`,
`CARGO_PROFILE_TEST_DEBUG=0`, `CARGO_INCREMENTAL=0` after duplicate debug artifacts
exhausted the development disk. These are local build settings; release profiles
and frozen footprint artifacts are unchanged. This verification makes no new
release-size or RSS claim. Source/log hashes are recorded in
[verification evidence](http-pool-transport-verification.json).

## Remaining boundaries

- Slice 3b (registry/catalog address references, retirement grouping and
  aggregate pool gauges) is not implemented.
- The eight canonical outbound pool CLI/environment keys remain unsupported
  until Slice 4. The three programmatic fields appear in `Config` dump output
  because `Config` derives `Serialize`; they are not public canonical keys.
- This delivery does not claim M2 completion, HTTP/2, proxy support, a new
  footprint measurement or Java runtime equivalence.
- The historical test-only RED evidence remains in
  `docs/testing/http-pool-transport-red.md`; the passing suite is now
  `crates/control-plane/tests/http_pool_transport.rs`.
