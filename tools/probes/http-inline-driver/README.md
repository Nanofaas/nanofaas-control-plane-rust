# Inline Hyper HTTP/1 driver ownership probes

Standalone diagnostic workspace; not a production dependency or a complete pool.
Uses the same locked Hyper/Tokio versions as the control plane. Both tests run
only against loopback TCP fixtures. Client connection drivers are never spawned.

```bash
cargo run --manifest-path tools/probes/http-inline-driver/Cargo.toml --locked --offline --bin nanofaas-hyper-inline-probe
cargo run --manifest-path tools/probes/http-inline-driver/Cargo.toml --locked --offline --bin early
```

The first probe owns `SendRequest` and the pinned `Connection` together. It
polls the driver concurrently with send/body collection/readiness, parks both
between requests, reuses one socket for two responses, then times out a third
request. The server observes EOF after cancellation; no extra socket is accepted.

The second probe sends 8 MiB to a fixture that reads headers and immediately
responds without draining the upload. A `Bytes::from_owner` witness shows that
the response completes while the payload is still retained. Dropping the
connection driver and sender synchronously releases that owner.

This supports evaluating an inline driver as a simpler ownership boundary than
an independently spawned connection task. It does not implement a pool or prove
TLS, pending fairness, idle remote-close detection, lifetime eviction, retirement,
shutdown integration, or production footprint. A parked driver is not polled:
a real pool must handle peer closure and readiness before reusing such an entry.
An early response must not return a still-uploading connection to idle or release
physical accounting while its driver still retains the body.

`observed.json` records actual output and source/lock hashes. Build binaries and
raw logs remain local. A current-thread Tokio runtime is used; fixture tasks are
spawned, client driver tasks are not.
