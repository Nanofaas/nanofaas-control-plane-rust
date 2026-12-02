# Bounded upstream response-buffer growth — Task 5c2e

Accepted after independent local verification on 2026-12-02. This corrects
requested buffer capacity; it introduces no configuration or refusal policy.

The actual upstream response collector used `Vec::extend_from_slice` after
checking body length. For a 1,000-byte limit and frames of 600 and 400 bytes,
it requested capacity 1,200. A deterministic two-frame HTTP body passed through
`reqwest::Response` and the real collector reproduced this: one test failed
with `capacity 1200 exceeds body cap`; the empty/oversize behavior test passed.

The existing ingress growth helper is now shared in `body_buffer.rs`. Both
collectors grow only after data arrives, request geometric capacity capped at
the configured body limit, and preserve content and existing errors. The same
upstream regression now returns 1,000 bytes with capacity 1,000. Empty output
still allocates nothing; 1,001 received bytes still produce the same error.

Verification actually run:

- Two upstream collector tests, including the reproduced RED/GREEN case.
- Six existing ingress body tests, including multiframe data, non-power-of-two
  limits, empty frames, declared oversize and malformed/drain ordering.
- Full workspace: 531 passed, 0 failed, 3 ignored; includes the private pool
  expiry tests accepted in this delivery. Clippy all targets and fmt passed.
- Real local production HTTPS: trusted 200, untrusted/wrong-host 502.
- Unchanged Rust SDK: function statuses 200/404/500. Python SDK: the same three
  statuses with retries, callbacks and keyed replay without another dispatch.
- Inventory: 40 cases, 15 M2 scenarios, 72 original configuration keys.
  All 262 SDK hashes unchanged.

The three ignored tests are two opt-in CLI tests and the separate private TLS
probe; they were not required to demonstrate this collector correction.
[Verification and tested source hashes](expiry-buffer-verification.json).

This does not bound aggregate concurrent response memory, allocator overhead,
transient reallocation copies, decoded answers or serialized deliveries.
No RSS reduction or new release footprint was measured. These remaining memory
budgets and final M2 measurement stay open.
