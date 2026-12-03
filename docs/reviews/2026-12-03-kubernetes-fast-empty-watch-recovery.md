# Root review — fast empty EndpointSlice watch recovery

Accepted as a private cfg(test) foundation after independent review on frozen source.

Original Java3-case oracle establishes fast clean message-free close (<2s)
relist/new RV, slow empty and ERROR403 reconnect at existing RV. The Rust
increment extends the existing body adapter with one boolean and an optional
observer-scoped Notify, measured before headers. No JSON watch parser, body
collection, native source fork, new dependency or extra client buffer.

Active registrations use namespace -> Arc<Notify>; guard Drop compares Arc
identity and unregisters. Old response handles cannot notify replacements.
Only discovery.k8s.io/v1 namespaced EndpointSlice routes get the recovery
attachment; generic watch EOF pacing remains unchanged. One namespace observer
per shared client; static native-bypass constructor reports unsupported.

Root corrections incorporated before acceptance:
- Restart initially dropped the body pacing timer and could flood LIST/watch.
  Owned cancellable recovery wait now precedes native watcher replacement.
- Generation registry/message counter replaced by Arc identity/boolean.
- Restrict notification to EndpointSlice routes, not every namespaced watch.
- Registration cleanup tested on startup error/cancellation and shutdown.
- No/empty resourceVersion must not trigger recovery.
- Biased selection gives pending recovery/cancellation precedence over a ready old EOF (source review; no separate delayed-poll integration probe).
- Fix fixture query matching (?&labelSelector) and await actual second watch,
  not just the published list view, before asserting namespace isolation.

Controls include repeated fast-empty cycles with paced request gaps; old view
until completed relist; slow empty, bookmark/message, non-success/non-watch,
other-resource and unversioned watch; body-error suppression; threshold boundary;
namespace isolation; replacement fencing; pending recovery cancellation while
shared client remains usable. Logical registration counts are not allocator/RSS
measurements. All execution local, fixtures use loopback, no VM/cluster.

D25 stays unapproved and incoming-service-only notifications remain unchanged.
This closes the fast-empty stale-version gap only. Existing in-band ERROR/EOF
reconnect timing and reset-on-event versus Java reset-on-headers remain explicit
limits, without claiming exact full protocol/timing parity. Bootstrap,
management timeout implementation, public provider/catalog/D23, optional-module
footprint and real-cluster behavior remain open.

## Independent acceptance

Root run49832 exited0:942 core tests passed,0 failed,1 ignored. Formatting and
Clippy all-targets passed; source hashes before/after were identical. Normal
core dependency tree matches the accepted pre-client tree;262 SDK files match
the frozen baseline. DeepSeek separately ran38 observer and9 body-adapter tests.
The earlier combined run exposed a test synchronization race (list publication
preceded second watch); the final independent full run includes its correction.

Commands: `cargo test -p nanofaas-control-plane --no-default-features --locked
--offline`; `cargo fmt --all -- --check`; `cargo clippy -p
nanofaas-control-plane --all-targets --locked --offline -- -D warnings`.
Receipt: [checks and hashes](../testing/m4-kubernetes-fast-empty-watch-recovery.json).
