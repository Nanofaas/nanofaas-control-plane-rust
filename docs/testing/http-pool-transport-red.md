# Production outbound pool adapter — Slice 3a test-only RED

Date: 2026-12-02. **Test-only delivery. Not accepted runtime functionality.**
Accepted private pool baseline `056899e` plus root documentation correction
`5b590cc`; Java reference `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

This delivery adds production-facing tests and the minimal programmatic
configuration scaffold required for them to compile. It does **not** implement
the adapter. Production dispatch still uses Reqwest and does not enforce the
new fields.

## Configuration scaffold only

Three plain public internal `Config` fields were added:

- `http_pool_max_connections`, default `500`
- `http_pool_pending_acquire_max_count`, default `1000`
- `http_pool_pending_acquire_timeout_ms`, default `45000`

They are validated as positive programmatic values. They are **not** canonical
CLI/environment keys yet and are not read by the Reqwest transport. At RED
time, existing `http_pool_max_idle_per_host` and `http_pool_max_hosts`
remained; the subsequent Slice 3a implementation removed them. Inbound
`max_connections` remains unrelated. No accepted claim says this scaffold
delivers pool support.

## Test suite

`crates/control-plane/tests/http_pool_transport_red.rs` exercises the real
Axum/AppState/TestServer dispatch surface with real local sockets:

1. Pool pending cap one refuses a third invocation with the exact warm
   `RUNTIME_HANDLER_SATURATED` message while the second waits and the first is
   held. Function concurrency is set high enough that a function-concurrency
   refusal cannot be mistaken for pool refusal. `maxRetries` is zero.
2. Pending-acquire timeout shorter than function timeout returns warm
   `EXTERNAL_TIMEOUT` with the configured function-timeout text and leaves the
   original active request held.
3. A short function timeout removes a pending acquisition before any POST; after
   the active socket is released, no late POST appears.
4. Shutdown with an idle keep-alive transport, a held transport and a queued
   acquisition keeps an `AppState` clone alive after `TestServer.shutdown`
   returns, then observes actual peer EOF and drained ownership.
5. URL path/query, Host and URL-embedded Basic credentials are preserved.
   Credentials are fixed nonsecret fixture values.
6. Sequential production invocations reuse one real keep-alive socket.

The private pool fixture is included via `#[path]`; `common::FakeUpstream` and
`TestServer` are reused. Spawned client requests use `try_request` so a shutdown
or refused connection returns an error instead of panicking a worker task. The
failures below are therefore assertion failures about missing integration, not
fixture panics.

## Actual focused run

```text
cargo test -p nanofaas-control-plane --test http_pool_transport_red --locked --offline -- --test-threads=1
running 7 tests
3 passed; 4 failed; 0 ignored
```

Passing preservation/scaffold cases:

- `programmatic_pool_config_defaults_and_positive_validation`
- `url_path_query_host_and_embedded_basic_credentials_are_preserved`
- `sequential_production_requests_reuse_one_keepalive_socket`

Failing production-integration cases and their actual first assertions:

```text
pool_pending_limit_refuses_third_without_another_upstream_request
  second invocation must wait for the cap-one slot instead of sending a request
  left: 2, right: 1 upstream requests

pending_acquire_timeout_uses_function_timeout_and_keeps_active_request
  pending acquisition timeout must not send a second upstream request
  left: 2, right: 1 upstream requests

function_timeout_removes_pending_without_late_post
  function timeout must remove the pending acquisition before it sends a POST
  left: 2, right: 1 upstream requests

shutdown_closes_idle_and_held_transports_while_state_clone_lives
  queued acquisition must not open a second outbound socket
  left: 2, right: 1 accepted sockets
```

Because each test stops at its first failing assertion, later expected
assertions in the same case were not reached. In particular the shutdown case
has not yet exercised its idle-transport peer-EOF, held-transport peer-EOF,
single-held-socket or drained-ownership assertions; the queued-acquisition
failure already proves the current Reqwest path sends a second outbound
connection instead of waiting.

The two preservation cases pass on the current Reqwest transport: path/query,
Host and Basic userinfo handling, and keep-alive reuse are baseline behavior to
preserve during adapter implementation.

## Compilation and focused checks

```text
cargo test -p nanofaas-control-plane --locked --offline --no-run
  all control-plane test targets compiled
cargo test -p nanofaas-control-plane --lib startup_input --locked --offline
  24 passed, 0 failed
cargo clippy -p nanofaas-control-plane --test http_pool_transport_red --locked --offline -- -D warnings
  passed
cargo fmt --all -- --check
  passed
```

No full workspace run was performed; the new behavioral cases are expected to
fail until the adapter exists.

## Scope and next step

No invocation implementation, pool algorithm change, SDK/Java edit, dependency
change, commit or push was made. Root owns plans, ROADMAP and accepted docs.
The next bounded call implements the adapter, owned body signal, error mapping,
maintenance integration and shutdown drain against this reviewed RED suite.

## Independent test review and actual RED

Root corrected the exact saturation message to omit the period not present in
the pinned Java exception. The early saturation observation now has 500 ms of
slack against a 3000 ms function deadline; the pending timeout observation has
750 ms of slack against a 3000 ms function deadline, with a 100 ms pool timeout.
These checks cannot pass merely because the function timeout eventually fires.
Held upstreams are released and client handles joined before the expected
failure assertions, so the baseline run does not leave blocked test work.

Shutdown now also captures ownership immediately when `TestServer.shutdown`
returns, while a separate bounded wait permits the peer to observe FIN.
The state clone remains alive. The immediate ownership check passed on this
baseline run; the later queued-socket count still fails before EOF assertions.
No child-task shutdown bug is claimed from that observation.

Independent command on the reviewed tests, before adapter implementation:

```text
cargo test -p nanofaas-control-plane --test http_pool_transport_red --locked --offline -- --test-threads=1
3 passed; 4 failed; 0 ignored
```

Actual first failures after correction:

- saturation did not refuse before the function deadline;
- configured pool deadline did not expire before the 3000 ms function deadline;
- short function's supposedly pending request reached the upstream (2 vs 1);
- shutdown scenario opened a second supposedly queued socket (2 vs 1).

The three preservation/scaffold cases still pass. This is actual failing
production-facing coverage before replacing Reqwest, not a controlled disabling
patch. Later assertions in each failing test are requirements to verify during
implementation, not independently passing evidence yet. Config's existing
Serialize derive also includes the three new programmatic fields in dump output;
canonical CLI/environment support remains unavailable. The scaffold is not
committed as a completed runtime feature.

## Post-implementation note

This document remains the historical test-only RED record. The Slice 3a
implementation subsequently promoted the pool, removed the obsolete
32-idle/128-host fields and passed the renamed suite
`crates/control-plane/tests/http_pool_transport.rs`; see
`docs/testing/http-pool-transport-progress.md` for actual implementation
evidence. The RED observations above are not claims about the implemented
runtime.

The subsequent review also separated the caller's wait budget from the function
deadline in the passing transport suite using an explicit `X-Timeout-Ms`. The
historical RED run above remains unchanged; no production timeout grace was
accepted to make the test pass.
