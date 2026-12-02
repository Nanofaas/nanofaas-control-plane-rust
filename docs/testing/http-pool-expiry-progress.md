# HTTP pool idle expiry and lifetime — Slice 2b

Date: 2026-12-02. **Private `#[cfg(test)]` policy support, not production
dispatch.** Accepted baseline `efef850`; Java reference
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Accepted after independent Codex review, simplification and verification.

This slice implements only idle reuse/expiry and maximum lifetime. Background
eviction, inactive-pool disposal, retirement and metrics remain next.

## Implemented behavior

- Private `PoolPolicy` carries only `max_idle_time` and `max_life_time`. The
  defaults are the Java idle default of 30 seconds and lifetime disabled
  (`Duration::ZERO`). No public configuration key is exposed.
- `max_idle_time` and `max_life_time` use `>=` boundaries. Zero disables the
  corresponding check.
- Each entry records a monotonic `created_at` and an optional `idle_since`.
  Creation time is preserved across reuse. Checkout clears `idle_since`, so an
  active exchange has zero idle duration; release sets it to the current time.
- Idle selection is least-recently-released first: the idle queue is a
  `VecDeque` with `push_back` on release and `pop_front` on checkout/grant.
  Pending FIFO remains separate and unchanged.
- Expiry is checked on acquisition, reusable release, and an explicit
  `HttpPool::sweep_idle(&DestinationKey)` method. The sweep is not scheduled;
  no background task, timer or driver is introduced.
- Idle and lifetime expiry remove the entry from idle, count it as `closing`,
  release the state lock, drop the actual IO, and only then lower `closing`.
  A drop witness verifies the physical count remains one while the idle IO is
  being destroyed.
- A lifetime-expired active entry is never aborted. The exchange completes and
  the entry is closed on release instead of being parked or granted.
- On a lifetime-expired release at the physical cap, the pending waiter is not
  popped early. The expired entry is dropped first, then the pending FIFO gets
  a fresh `ConnectPermit`; the physical cap is respected throughout.
- A grant already changes ownership to acquired. A receiver that polls later
  does not trigger active lifetime cancellation. Dropping a granted entry or
  permit still closes/reclaims its IO and slot exactly once.

## RED before implementation

The new tests were added against the existing pool with policy fields present
but unused, and the explicit sweep as a no-op. Actual focused run:

```text
cargo test -p nanofaas-control-plane --lib http_pool --locked --offline
23 passed; 6 failed; 1 ignored

expired_idle_is_skipped_without_sweep: accepts 1, expected 2
idle_fifo_reuses_oldest_socket: paths [["/a"], ["/b", "/c"]],
  expected [["/a", "/c"], ["/b"]]
idle_sweep_closes_peer_and_accounts_after_io_drop:
  physical at drop usize::MAX, expected 1
lifetime_is_preserved_across_reuse: accepts 1, expected 2
long_active_exchange_survives_lifetime_and_closes_on_release:
  physical 1, expected 0
pending_waiter_gets_fresh_socket_after_expired_release:
  accepts 1, expected 2
```

The RED failures were the intended behavior gaps: LIFO idle reuse, no expiry
checks, a no-op sweep, and no lifetime timestamp preservation.

## Independent final verification

```text
cargo test -p nanofaas-control-plane --lib http_pool --locked --offline
30 passed, 0 failed, 1 ignored

cargo test -p nanofaas-control-plane --lib --locked --offline
223 passed, 0 failed, 1 ignored

cargo clippy --workspace --all-targets --locked --offline -- -D warnings
passed

cargo fmt --all -- --check
passed
```

The final library count includes the two response-buffer regression tests
accepted in the same delivery. Full workspace: 531 passed, 0 failed, 3 ignored
(two opt-in CLI tests and the environment-driven TLS probe).
`Cargo.lock` is unchanged. The only dependency change is the test-only
`test-util` feature on the existing dev-dependency `tokio`, used for paused
Tokio time in the expiry tests.

## Tests and witnesses

The new tests use actual loopback sockets plus paused Tokio time and bounded
yield loops; no wall-clock sleeps are used for expiry boundaries.

- Two distinct sockets prove idle LRU order (`connection_paths` records which
  socket served which path); pending FIFO is unchanged.
- An expired idle entry is skipped on acquisition without calling sweep, and a
  fresh socket is opened.
- The explicit sweep closes the peer and a drop witness observes physical count
  one during IO destruction, then zero.
- Creation time survives reuse: 20 ms reuse plus 80 ms idle crosses a 100 ms
  lifetime and forces a new socket.
- A long active exchange survives a 10 ms lifetime, returns its answer, and is
  closed on release; the next acquisition opens a fresh socket.
- Zero lifetime disables expiry even after an hour of paused time.
- A long active exchange past the idle duration is still reusable, proving idle
  duration is zero while acquired.
- At cap one, a pending waiter receives a fresh socket after the released entry
  is lifetime-expired.
- Dropping the receiver of that fresh permit reclaims the connecting slot
  without opening a socket; the next acquisition connects normally.

## Independent review

Codex replaced rebuilding the idle deque on every scan/acquisition with one
in-place rotation. Healthy entries preserve their order and queue allocation;
only expired entries move to the list dropped outside the mutex. An independent
three-socket test expires the middle idle entry and verifies the two survivors
still serve requests in FIFO order. It passed on its first run; it is additional
verification, not a bugfix RED/GREEN claim. The test-only drop witness now uses
Weak ownership instead of retaining a cycle through the pool.

The actual implementer RED output was independently checked: 23 passed,
6 intended failures, 1 ignored, before implementing the policies. Final local
checks include the TLS cancellation peer-EOF regression. Inventory remains
40 contract cases, 15 M2 scenarios and 72 original keys; all 262 SDK file hashes
are unchanged. [Recorded verification and source hashes](expiry-buffer-verification.json).

## Limitations and next work

- No background eviction scan, inactive-pool disposal, retirement integration,
  pool metrics or public configuration are delivered.
- No per-connection timer or task exists. `sweep_idle` is explicit only; the
  maintenance slice will decide its scheduling and pending-scan interaction.
- The tests are deterministic local loopback tests with actual socket closure,
  not a stress test or Java runtime oracle.
- No private-pool five-case TLS harness or opt-in CLI rerun was needed for
  expiry-only changes. Production HTTPS and unchanged Rust/Python SDK probes
  ran for the accompanying response-buffer correction, documented separately.
- No RSS or binary-size improvement is claimed. Private zero idle duration
  disables expiry for fixtures; canonical configuration will normalize
  nonpositive idle input to the Java default before constructing the policy.

**Next:** background maintenance and inactive disposal, then production
integration. Slice 2/M2 is not complete.
