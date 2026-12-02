# Hyper pool background-connect diagnostic

This standalone, test-only workspace demonstrates one obstacle to using a connector
semaphore as a replacement for Java's pending-acquisition policy. It is not part of
the control-plane build and adds no production dependency.

The actual pinned Hyper client races pool checkout against establishing a connection.
When an idle connection becomes available after connecting has started, checkout wins
but Hyper keeps the losing connector future running in a background task.

The probe uses a real loopback HTTP/1 server and a connector whose socket owns one
semaphore permit until the socket drops. One permit limits physical connections to one.
A first response is held while a second request waits for the permit; releasing the
first response lets both requests finish by reusing the same physical connection.
The second connector future remains pending until its two-second acquisition timeout.

With the local Rust toolchain activated, build once and bound the diagnostic run:

```bash
cargo build --manifest-path tools/probes/http-pool-background-connect/Cargo.toml --locked --offline
timeout 10s cargo run --manifest-path tools/probes/http-pool-background-connect/Cargo.toml --locked --offline --quiet
```

The offline commands require the locked dependencies already cached. Expected output:

```text
completed_requests=2 connector_calls=2 sockets=1 pending_after_both_responses=1
after_acquire_timeout: sockets=0 pending=0
```

The program asserts these observations. The client is dropped before the final wait;
all pending connector work and physical sockets then drain to zero. `observed.json`
records the actual result and source/lock hashes. The dependency versions are pinned
by `Cargo.lock`; the implementation inspected was hyper-util 0.1.21,
`src/client/legacy/client.rs`, `one_connection_for`, specifically its branch that
spawns an already-started losing connection future.

This demonstrates that a socket-lifetime permit can bound physical connections, while
pending connector futures do **not** equal pending user acquisitions. Any adapter must
handle that difference before claiming the Java pending limit, cancellation or metrics.
The probe does not test TLS, HTTP/2, a full connection-pool adapter, the Java server,
CPU/RSS performance or the production control plane.
