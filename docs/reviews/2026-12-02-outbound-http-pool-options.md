# M2 outbound HTTP pool — architecture decision and review

Status: **Route B selected by Codex under delegated architecture authority**;
production transport Slice 3a [accepted after independent review](../testing/http-pool-transport-progress.md);
lifecycle/metrics/configuration remain pending. DeepSeek analyzed the alternatives; root reviewed the
source, verified dependency versions and executed the linked diagnostics.
No SDK or Java changes. Java baseline:
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
[Implementation plan](../superpowers/plans/2026-12-02-outbound-http-pool.md).

## Decision

Use an owned HTTP/1 pool on Hyper and Rustls, already in the lockfile. Each
entry owns its `SendRequest` and pinned connection driver. Drive both inline
while executing a request, and retain both while idle. This avoids separate
client driver tasks and the proposed ownership-transfer/acknowledgement scheme.
Do not change existing invocation guards to Weak references merely to support
that discarded scheme. Standard libraries continue to parse HTTP, URLs and TLS.

The eight unsupported canonical HTTP pool keys stay explicitly unsupported
until implemented. No user approval is needed for this architecture choice:
it implements the existing complete-port scope. Keeping those keys unsupported
permanently would instead require an explicit compatibility/scope decision.

## Why the native client pool is insufficient

Current Reqwest exposes idle timeout and maximum idle count, not the Java total
physical cap, bounded pending acquisition, lifetime and retirement policy.
Its connector layer has a private response type and cannot wrap the final IO
lifetime. A concurrency layer limits simultaneous connects, not live sockets.
A request semaphore does not account for idle physical connections.

Hyper-util's legacy client races idle checkout with a new connection. If idle
checkout wins after connection work started, it can spawn the losing connect
in the background. The [executed cap-one diagnostic](../../tools/probes/http-pool-background-connect/README.md)
completed two requests on one socket while one connector acquisition remained
pending. Thus a physical socket permit is possible, but pending connector
futures are not equivalent to pending user requests. Reusing that pool plus
extra counters would not implement the required policy.

Public `capture_connection` / `Connected::poison` hooks can invalidate already
captured connections. They do not intercept expired checkout or account for
unused background connects, so they do not close this gap.

## Pinned Java behavior

Sources: `HttpClientProperties`, `HttpClientConfig`, `DispatchConnectionPool`
and `ExternalDispatcher` under `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/`.

| Property | Default | Required effect |
|---|---:|---|
| connect-timeout-ms | 5000 | TCP connection timeout, after DNS |
| max-in-memory-size-mb | 16 | Response body cap; already supported |
| max-connections | 500 | Physical allocation per destination, including connecting/active/idle |
| pending-acquire-max-count | twice normalized max-connections | Bounded pending acquisition |
| pending-acquire-timeout-ms | 45000 | Pending acquisition deadline |
| max-idle-time-ms | 30000 | Idle expiry; already supported |
| max-life-time-ms | 0 | Maximum lifetime; zero disables |
| eviction-interval-ms | 5000 | Background idle eviction cadence |
| inactive-pool-dispose-interval-ms | 5000 | Empty-pool scan cadence |
| pool-inactivity-ms | 30000 | Empty-pool retention |

Pending overflow maps to warm 503 `RUNTIME_HANDLER_SATURATED`. Acquisition
expiry maps to 504 `EXTERNAL_TIMEOUT`; its message uses the configured function
timeout, even when acquisition expired sooner. Other TCP/TLS/protocol failures
map to 502 `EXTERNAL_ERROR`. A shorter outer function deadline takes precedence.
A caller disconnect or synchronous waiter 408 does not cancel the detached
execution; function expiry, administrative expiry and shutdown do.

### Dependency source verification

Root downloaded official Maven sources, not a full Java build. The
[artifact provenance](outbound-pool-source-artifacts.json) records URLs, SHA-256
and byte counts. Spring Boot 4.2.0 imports Reactor BOM 2026.0.0, which selects
Reactor Netty **1.4.0** and reactor-pool **1.3.0**; Netty is **4.2.20.Final**.
The older version mentioned in a Java comment is not the dependency authority.

- `HttpClientConfig:386-388` defaults to HTTP11. `channelHash:125-133` includes
  protocol and SSL provider.
- `PooledConnectionProvider:135` keys its own map by remote address plus channel
  hash. `PoolKey:817-855` also includes lowercased FQDN for resolved addresses.
  The port and SSL pipeline distinguish relevant destinations in this fixed
  client configuration; do not claim a universal origin-key equivalence for
  arbitrary Reactor clients with different channel configurations.
- `SslProvider.Build:508-516` defaults handshake timeout to 10000 ms and applies
  it to `SslHandler`. `SslHandshakeTimeoutException` extends
  `SSLHandshakeException`, not the timeout classes recognized by
  `ExternalDispatcher:210-217`: an ordinary stalled handshake yields 502 unless
  an earlier function deadline yields 504.
- `ConnectionProvider:624-630` rejects negative pending counts except -1.
  Overflow of twice a positive Java int yields an even negative value below -1,
  so the derived fallback already fails startup. Rust checked arithmetic is
  equivalent for this failure. A positive explicit pending cap bypasses it.
- `PoolAcquireTimeoutException` extends `java.util.concurrent.TimeoutException`;
  pending-limit exceptions are explicitly translated by NanoFaaS to refusal.
- `PoolBuilder:277-279,554-556` composes lifetime into the eviction predicate;
  `SimpleDequePool:148-160,353,537` checks idle scan, acquire and release.
  Maximum lifetime does not forcibly interrupt an active request.

These are source-verified claims, not an executed full Java server oracle.
Reactor Netty `TransportConnector:155-180,226-264,284` retries resolved addresses
sequentially with unchanged channel options; Netty `AbstractNioChannel:305-318`
applies the full timeout to each channel. Hyper-util instead divides its timeout
and can run two Happy Eyeballs connects concurrently. A single pool reservation
would then cover two connecting sockets. Use standard Tokio DNS lookup followed
by sequential single-address connects, each with the full TCP timeout. DNS is
outside that timer; the overall function deadline still bounds the operation.
Source verification does not establish identical resolver address ordering or
wall-clock timing across platforms.

### Acquisition keys versus retirement grouping

`DispatchConnectionPool.onRegister/onRemove:155-177` tracks references by
**host and port**, after `endpointAddress:275-287` chooses a default port and
discards the scheme. Netty `disposeWhen:262-268` matches address, ignoring the
pipeline key. Acquisition pools can therefore separate HTTP and HTTPS on the
same explicit port while retirement groups them together.

Changing a function from HTTP to HTTPS at the same host/explicit port does not
immediately retire the old protocol pool. Removing one function retains the
address while another references it; removing the last reference retires all
protocol pools at that address. The inactive scan similarly disposes addresses
selected from empty pools. Preserve this distinction and test it explicitly;
two servers on different ports prove only port separation.

## Ownership proof and implementation obligations

The [inline driver diagnostics](../../tools/probes/http-inline-driver/README.md)
ran with real loopback sockets at commit `43d8ef2`:

- Two complete responses reuse one connection. Timing out a third held request
  drops the driver and the peer observes EOF. No client driver task is spawned.
- An early response to an 8 MiB request arrives while its payload is retained.
  A `Bytes::from_owner` witness observes synchronous payload release when the
  driver and sender are dropped.

Consequently, response completion alone must never release the physical input
charge/reader/concurrency slot or return an uploading connection to idle. The
implementation must finish both directions or close the connection first.
These probes do not yet prove TLS, idle peer-close handling, pending fairness,
shutdown integration or the complete pool. Those are acceptance tests in the plan.

Idle entries must be checked for closure/readiness and expiry before reuse.
Pending acquisition must remove canceled waiters, preserve FIFO and release
any granted resource if its receiver disappears. Close rejects new/pending
acquisitions and closes idle entries; production shutdown also cancels the
owners of active leases. Destructors must not relock an already-held pool mutex.
No speculative framework, untracked background connect or strong ownership cycle.

Per-destination limits are not aggregate limits. Retired live work can outlast
its registry entry or logical result and must retain its own resource charges.
Do not infer a hard global socket bound from current registered functions or
logical execution counters. Aggregate memory budgets remain separate M2 work.

## TLS, URL behavior and sequencing

Use `url::Url`, preserving the existing Reqwest path/query, default ports, IDN,
userinfo and Host behavior; no custom URL parser. Preserve existing platform
verification and SSL_CERT_FILE/SSL_CERT_DIR tests, without claiming JVM trust
store equivalence. No redirects, proxies or HTTP/2 are introduced.

A timeout around `HttpsConnector` would include DNS/TCP as well as TLS. For a
separate handshake budget, connect through the sequential Tokio helper first, then await
`tokio_rustls::TlsConnector` under the 10-second timer. The already-locked
`hyper_rustls::MaybeHttpsStream` and configuration extension avoid custom IO
wrappers and preserve platform trust. The outer function budget still spans
acquisition, connection and response collection.

First implement and test the private HTTP foundation, then TLS and full pool
policies. Only then replace production dispatch and expose the canonical keys.
Do not temporarily regress working HTTPS or accept lifecycle settings before
their effects exist. Keep Reqwest as a test dependency where useful. Measure
the final release artifact after integration; the current intermediate footprint
is not an estimate of the new pool's cost.
