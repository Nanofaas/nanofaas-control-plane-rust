# M2 Task 2b bounded retry scheduling

Status: implemented and locally verified on 2026-12-01; independent Codex
review is pending. This is **not** acceptance of Task 2 or of M2. Idempotency,
LOCAL, durable catalog, the asynchronous queue and the remaining modules are
still unimplemented.

## Implemented behaviour

- `maxRetries` is the number of additional attempts. The Java default 3 means
  four total attempts on a persistent platform failure; `maxRetries=0` keeps
  the accepted single-attempt behaviour.
- Every attempt preserves the original execution id, the raw canonical input,
  the trace id and the filtered metadata/headers; only `X-Dispatch-Attempt`
  increases. The upstream envelope is rebuilt from the raw input value, not
  copied from the client's ingress envelope.
- A marked function-selected 429 or 500 is a successful invocation envelope and
  is never retried. Unmarked failures are retried; only unmarked 429/503 carry a
  `Retry-After` hint. A callback failure is retried on the local backoff;
  callback response headers are not treated as a transport retry hint, matching
  `DispatchResult.warm`.
- Timing policy in `src/retry.rs` mirrors `RetryBackoff`: capped exponential
  base (100 ms initial, 2 s maximum by default), equal jitter in the upper half
  of the base (`[base/2, base)`), a 1 ns floor, and the later of local
  eligibility and the upstream hint. Rust's standard `Duration / 2` preserves
  fractional seconds, so 1 s halves to 500 ms.
- `Retry-After` supports delta-seconds and HTTP dates through `httpdate`.
  Duplicate differing values are invalid (identical values are allowed), values
  are trimmed as Java `String.trim`, all-digit overflow is effectively never,
  and a past hint cannot shorten the local backoff. Wire dates are translated
  to the monotonic clock once, at header receipt.
- A retry due at or after the execution's monotonic lifetime is not scheduled;
  equality loses. A due retry that is dispatched after the lifetime is refused
  before starting I/O.
- One admitted execution owns its bounded retry wait and canonical input. No
  second public admission, unbounded channel or per-retry detached task is
  created. Outstanding retries are bounded at the Java direct-scheduler limit
  of 264 (`8 + 256`).
- Physical concurrency is acquired per attempt and released only when that
  transport drains. A waiting retry holds no capacity. When due, it tries the
  lease once: an unavailable lease, a changed function generation or the
  264-job bound refuses the retry with the triggering failed answer
  (`AttemptCompletion.concludeExhaustedRetry`), never with a new capacity error
  and never by waiting for the held transport.
- Logical execution quota is released only at invocation settlement. The
  canonical input and physical transports remain owned until their actual
  drain, including callback-first and timeout races.
- A callback failure eligible for a retry does not notify the caller. Stale
  positive attempts are fenced after the next attempt is prepared; a callback
  for the queued next attempt is accepted; a terminal callback cancels the
  pending retry; and a late HTTP answer after callback preparation cannot
  terminate or replace the invocation.
- Deleting a function retires its waiting retries immediately (registry
  generation fencing), and shutdown cancels both waiting retries and undrained
  transports.

## Configuration and API surface

`Config` now exposes `retry_initial_backoff_ms` (100), `retry_max_backoff_ms`
(2000) and `retry_max_outstanding` (264), with validation of positivity, ordering
and the lifetime attempt budget. The CLI accepts the matching
`--retry-*-ms`/`--retry-max-outstanding` flags and `--dump-config` reports them.
Full Spring environment binding remains Task 5. The retry capability refusal was
removed; LOCAL/DEPLOYMENT, idempotency, public enqueue and module refusals remain.
The OpenAPI document is at `x-nanofaas-m2.increment = 2b`.

## Evidence actually run

- `cargo test -p nanofaas-control-plane --offline --test retry_scheduling`:
  12 passed (four attempts, recovery, raw input/trace identity, marked 429/500,
  no early failure notification, stale/queued callback fencing, terminal
  callback cancellation, capacity refusal, waiting ownership, late HTTP,
  lifetime, shutdown).
- `cargo test -p nanofaas-control-plane --offline --test retry_timing_review`:
  2 Codex-owned arithmetic regressions passed (odd-second halving and the
  capped 1 s base).
- `cargo test -p nanofaas-control-plane --offline --test retry_ownership_review`:
  9 Codex-owned real-TCP regressions passed, including the 264-job bound,
  generation retirement, conflicting obs-text `Retry-After`, and shutdown of an
  undrained transport after retry refusal.
- `cargo test -p nanofaas-control-plane --offline --lib`: 25 passed, including
  the Codex-owned checks for expiry without a maintenance tick, delayed
  transport submission, generation-gap retirement and cancellation retaining
  input until the transport future drops.
- The full `cargo test -p nanofaas-control-plane --locked --offline
  --no-fail-fast` suite (120 tests) passed; the 40 original fixture cases are
  unchanged, with the two maxRetries registration deviations now using their
  preserved Java expectations. `cargo fmt --all -- --check` and
  `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`
  passed.

These are real local TCP tests against a fake upstream, not the Java runtime.
Codex independently ran the full workspace, formatting and Clippy; the nine
HTTP reviews, two timing regressions and four private ownership/lifetime
regressions passed. The unchanged Python SDK passed three actual callback +
retry cases (function-selected 200/404/500): exactly two physical dispatches,
unchanged execution ID/input/trace, attempt 2 callback accepted with 204, and no
retry of the marked function result. The unchanged Rust SDK passed its three
200/404/500 integration cases; HTTPS passed three certificate cases, and two
real CLI process tests passed. Metadata/OpenAPI checks passed (1 + 3).

The inventory checker and 52 Python tests passed: 40 original fixtures,
15 scenarios, 72 configuration keys, 116 pinned sources. All 262 tracked SDK
file hashes and original contract fixtures remain unchanged. No Java runtime
execution or unavailable SDK runtime is claimed.

The 264-job test initially exceeded the local TCP listener backlog with 264
simultaneous arrivals. Codex measured listen-overflow counters and bounded test
arrivals to 32 while keeping all 264 retry jobs parked concurrently. Three
repeats passed with zero new listen overflows; this is a harness correction,
not evidence that the ownership fix cured TCP resets.

## Limits

- No idempotency, LOCAL, durable catalog or public queue. Integrated Task 2c
  expiry/deletion/shutdown/saturation, CLI and SDK checks are accepted; the CLI
  process cases exercise ordinary invocation, while retry-specific SDK evidence
  comes from the Python callback/retry probe.
- No `function_retry_total` metric yet. The retry-waiting counter is a policy
  count, not total heap accounting.
- Retained transport bytes and large metadata with early callbacks still need
  the Task 5 edge budget; the canonical input ownership is shared by the
  coordinator and each physical transport, and attempts share the immutable request body through `Bytes` clones
  without copying its payload or adding a dependency.
- The M1 release footprint remains the published baseline; no new release
  artifact measurement is claimed here.

Codex accepts M2 Tasks 2b/2c on this evidence. M2 remains incomplete.
