# HTTP pool foundation — Slice 1

Date: 2026-12-02. **Accepted after independent root review and fixes, test-only.**
Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
The private `#[cfg(test)]` module does not change production dispatch, expose
configuration or make a module available. SDKs and Java remain unchanged.
[Architecture](../reviews/2026-12-02-outbound-http-pool-options.md) and
[remaining implementation plan](../superpowers/plans/2026-12-02-outbound-http-pool.md).

## Behavior verified

- URL-based destination keys normalize IDN/default ports and separate protocols
  and ports. Plain HTTP is supported privately; HTTPS explicitly fails.
- Physical allocation includes connecting, active, idle and closing entries.
  Pending FIFO has its own cap, timeout and cancellation cleanup. Actual local
  server accept counts verify cap-one reuse and refusal without another socket.
- Each entry owns its sender and pinned Hyper driver. No client driver task or
  background losing connect is spawned. Lease drop closes IO synchronously.
- Grant/receiver-drop cleanup, pending timeout/cancellation, FIFO ordering,
  active cancellation/peer EOF and idle peer closure have executable cases.
- An early reply to an 8 MiB upload retains the payload until connection drop.
  A drop witness observes physical accounting still at one during payload
  destruction, then zero; the entry is not returned to idle.
- Reuse now requires a successful exchange, upload release and protocol
  readiness after polling the driver. Abandoning an incomplete response closes
  the connection. Starting another exchange resets prior reusable state, so
  canceling it cannot reuse a previous successful result.
- Close fences destination creation under the map lock, rejects new/pending
  acquisitions and closes idle entries. Borrowed active leases retain their IO
  until released/dropped. Connect completion after close keeps IO counted until
  destruction.
- Standard Tokio DNS lookup precedes sequential single-address TCP attempts,
  each with the full five-second timeout. There is no Happy Eyeballs pair of
  sockets under one allocation. A local reserved-but-not-listening address
  followed by a live listener verifies refusal/fallback and TCP_NODELAY.

## Independent review and evidence

DeepSeek implemented the foundation and 15 behavior tests. Root observed the
actual initial run: 15 compiled tests failed with `not yet implemented`; the
raw tool output is retained locally in `.local/http-pool-slice1-red-raw.txt`.

Root added regressions that reproduced two unsafe reuse cases: incomplete
response and cancellation of a second exchange on the same lease. Both failed
with one entry incorrectly returned to idle. A third test models closure
between the optimistic check and destination lookup: it reproduced creation
of an open destination after close. This is a controlled interleaving test,
not a claim of exhaustive multithread stress. All three pass after root fixes.
Root also replaced the connector after source review showed its default
parallel address fallback could exceed the physical reservation count.

Final independent checks, after all code changes:

```text
cargo test -p nanofaas-control-plane --lib http_pool --locked --offline
19 passed, 0 failed
cargo test -p nanofaas-control-plane --lib --locked --offline
210 passed, 0 failed, 0 ignored
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
passed
cargo fmt --all -- --check
passed
python3 -I scripts/check_contract_inventory.py --source ../nanofaas
40 contracts, 15 M2 scenarios, 72 original configuration keys verified
SDK source SHA-256 comparison
262 unchanged files
```

Logs and tested-source hashes are retained locally under
`.local/http-pool-root-*`. No full workspace runtime/SDK/CLI/TLS rerun was
needed for this private test-only module. Socket fixtures run locally; no VM
or application test on the inference server was used.

## Scope and next work

No production pool, public HTTP configuration, TLS, eviction, inactive disposal,
retirement integration or exported pool metrics are delivered by this slice.
No RSS, binary-size or aggregate physical-memory bound is claimed.
Destination replacement policy is still pending; different-port isolation is
not a retirement integration test.

The current internal fixture API supplies an upload-owner marker alongside the
request body. Production integration must tie that marker to the actual body
ownership; it is not a public caller-provided assertion. Key/path/Host parsing
is covered, while full outbound userinfo/auth compatibility remains integration
work. Parked-driver readiness is a hint, not a guarantee against a peer closing
immediately afterward; never blindly replay a possibly dispatched POST.

The fallback test uses immediate loopback refusal, not a real stalled SYN or
an exhaustive DNS timing comparison. Sequential per-address timeout policy is
also source-reviewed; resolver ordering remains platform dependent.

**Next: private TLS support and then complete pool policies.** Only after those
checks may production dispatch be replaced and canonical keys exposed. Keep the
working production HTTPS path intact throughout the staged implementation.
