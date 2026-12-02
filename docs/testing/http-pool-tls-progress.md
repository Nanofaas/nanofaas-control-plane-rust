# HTTP pool TLS support — Slice 2a

Date: 2026-12-02. **Private `#[cfg(test)]` transport support, not production
dispatch.** Baseline `051f06b`; Java reference
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Accepted after independent Codex review and local verification.

This slice adds HTTPS transport to the inline-driver pool foundation. It does
not wire the pool into production, expose configuration, remove reqwest or add
eviction/lifetime/retirement/metrics. SDKs and the Java checkout are unchanged.

## Implemented behavior

- The entry driver now owns `hyper_rustls::MaybeHttpsStream<TokioIo<TcpStream>>`
  for both schemes. Plain HTTP remains `MaybeHttpsStream::Http`; HTTPS is
  `MaybeHttpsStream::Https` around a `tokio_rustls` client stream. The driver
  remains pinned and owned inline; no client-driver task or `JoinHandle` is
  introduced.
- One lazily built `rustls::ClientConfig` is shared by all destinations in a
  pool. Construction selects the already-locked `aws-lc-rs` provider
  explicitly, uses safe default protocol versions, then
  `ConfigBuilderExt::try_with_platform_verifier()` and
  `.with_no_client_auth()`. Construction failures are cached and returned as
  `PoolError::TlsConfig`; the fallible API is used instead of the panicking
  `with_platform_verifier()`.
- OS trust is delegated to `rustls-platform-verifier`. The harness observes
  `SSL_CERT_FILE` / `SSL_CERT_DIR` in a fresh child process; the test process
  never mutates its own environment or system trust.
- DNS lookup remains outside the TCP timeout. TCP addresses are attempted
  sequentially with the full five-second timeout each, preserving the Slice-1
  single-socket-per-reservation behavior.
- The fixed ten-second TLS handshake timer starts only after TCP succeeds. DNS
  and TCP are not wrapped in that timer. Pending-acquisition timeout still
  applies only while a request is queued; it does not bound the first
  connection or handshake.
- The connecting reservation is held through DNS, TCP and TLS by the existing owning `ConnectPermit`
  local, declared before IO. On TLS/config failure or outer cancellation, the IO
  is dropped before the reservation is released. On success the reservation is
  converted to active exactly once.
- TLS verification/protocol failures return `PoolError::Tls`; the dedicated
  ten-second deadline returns `PoolError::TlsHandshakeTimeout`. The obsolete
  private `HttpsUnsupported` variant and scheme rejection were removed. HTTPS
  destination-key normalization (scheme, normalized host, default/known port)
  remains unchanged, and there is no cleartext fallback.
- HTTP-only behavior from Slice 1 is unchanged: destination fencing, FIFO
  pending, grant/receiver-drop cleanup, reuse-after-upload-and-readiness,
  incomplete-response closure, early-response payload ownership, idle peer
  close detection and close semantics.

## Probe contract

`http_pool::tests::tls_probe_from_environment` is ignored by default and runs
in a fresh test-binary child for each harness case. It reads
`NANOFAAS_POOL_TLS_ENDPOINT` and `NANOFAAS_POOL_TLS_CASE`, uses a cap-one pool
with pending limit one and a one-second acquisition timeout, and prints exactly
one `POOL_TLS_PROBE_RESULT=` JSON line.

- `trusted`: two sequential JSON POSTs with the exact body
  `{"input":{"check":"trusted"}}`; both responses are `200` with
  `{"transport":"TLS"}`. A real body-owner marker proves the request payload
  was dropped before release. The harness verifies two requests on one TLS
  socket.
- `untrusted` / `wrong-host`: acquisition fails with `PoolError::Tls` before an
  application request; physical/connecting/pending counters return to zero.
- `handshake-timeout`: a fixture accepts TCP and never answers TLS. The result
  is `PoolError::TlsHandshakeTimeout` after about ten seconds, not the
  one-second pending timeout; counters return to zero.
- `outer-timeout`: the same stalled fixture is acquired under a 200 ms outer
  timeout. The outer deadline fires, the acquisition future is dropped, and
  counters return to zero before the ten-second TLS timer.

The probe result includes only the case, outcome, request count, elapsed
milliseconds and post-close physical count; it contains no credentials or
certificate/key material.

## Controlled negative verification

The implementer did not run the requested pre-implementation failing probe.
After implementing TLS, it executed a controlled negative verification before
the final passing run:
the baseline HTTPS rejection (`PoolError::HttpsUnsupported`) was temporarily
restored in `HttpPool::acquire`, the test binary was rebuilt, and the TLS
harness was run. The trusted probe failed exactly as expected:

```text
trusted: probe exited 101
test http_pool::tests::tls_probe_from_environment ... FAILED
panicked at crates/control-plane/src/http_pool.rs:
trusted acquire: HttpsUnsupported
```

The temporary rejection was then removed, the final binary rebuilt, and the
GREEN checks below run. The RED run was a controlled reproduction of the
baseline behavior, not a separately preserved pre-implementation log.

## Independent final checks run

```text
cargo test -p nanofaas-control-plane --lib http_pool --locked --offline
20 passed, 0 failed, 1 ignored

cargo test -p nanofaas-control-plane --lib --locked --offline
211 passed, 0 failed, 1 ignored

cargo clippy --workspace --all-targets --locked --offline -- -D warnings
passed

cargo fmt --all -- --check
passed
```

`Cargo.lock` changed only by adding `hyper-rustls` and `tokio-rustls` to the
control-plane package and `rustls-platform-verifier` to hyper-rustls's feature
dependency list. No versions were upgraded; `hyper-rustls 0.27.10` and
`tokio-rustls 0.26.6` were already locked.

Local TLS harness, actual child-process TLS (not source reasoning):

```text
python3 -I scripts/check_http_pool_tls_local.py --test-binary <test-binary>
testBinarySha256 69bd71d2d38a99f18d52674205fd3fc3a2280e313144f4cd86b4759d81d8744b
harnessSha256    13e1b62caf4acf389ccded35c2fec4834203d215098fbdb3078781985de7091d
trusted            success,          2 requests, one TLS connection
untrusted          tls_error,        0 requests
wrong-host         tls_error,        0 requests
handshake-timeout  handshake_timeout, 10264 ms, 0 requests
outer-timeout      outer_timeout,     278 ms, 0 requests
physical_after_close 0 in every case
```

The stalled fixture observed one accepted socket and peer EOF in both timeout
cases. That observation is taken after the probe child exits, so it does not
alone prove the socket was drained before process exit.

## Independent review

Codex removed the redundant `PermitGuard` wrapper: `ConnectPermit` already owns
cleanup, and its local is declared before the attempt's IO. The final focused
and library tests and five TLS harness cases above ran after that change.

The independent `http_pool_tls_root_review` test waits for an actual ClientHello,
drops the owned acquisition future, verifies physical count zero, and observes
peer EOF while the Rust process and peer task remain alive. This closes the
post-child-observation gap for handshake cancellation; it does not claim an
exhaustive concurrent cancellation stress test. It passed on its first run and
is additional verification, not a bugfix RED/GREEN claim.

Contract inventory: 40 cases, 15 M2 scenarios, 72 original keys. All 262 pinned
SDK file hashes remain unchanged. [Recorded TLS observations](http-pool-tls-observed.json)
include the test binary, harness and source hashes.

Reproduce the harness by obtaining the library test executable from the
`compiler-artifact.executable` record emitted by:

```bash
cargo test -p nanofaas-control-plane --lib --no-run --locked --offline --message-format=json
python3 -I scripts/check_http_pool_tls_local.py --test-binary <executable>
```

## Limitations and next work

- No production pool integration, public configuration keys, reqwest removal,
  HTTP/2, redirects or proxy support are delivered by this slice.
- No eviction, inactive disposal, retirement, metrics or connection-lifetime
  policy is implemented; those remain the next pool-policy slice.
- TLS trust and hostname verification are exercised locally against ephemeral
  certificates. The harness covers trusted, untrusted, wrong-host, stalled
  handshake and outer cancellation; it is not an exhaustive platform matrix.
- The untrusted/wrong-host fixture reports zero accepted connections because
  Python's TLS-wrapped `accept()` fails during the handshake before its request
  accounting. The probe still proves no application request reached the
  handler.
- Handshake timeout is measured around 10.27 s; exact wall-clock timing remains
  scheduler dependent. The outer-timeout case is a 200 ms cancellation witness,
  not a general function-deadline integration test.
- No RSS, binary-size, full workspace runtime, SDK or production-server rerun is
  claimed for this `cfg(test)`-only transport.

**Next:** complete the remaining pool policies, then integrate production
dispatch and expose only keys whose semantics are actually implemented. Keep
the working production HTTPS path intact until that integration is reviewed.
