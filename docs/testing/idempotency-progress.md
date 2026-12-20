# M2 Task 3a/3b idempotency store and HTTP ownership

Status: **Tasks 3a and 3b independently accepted by Codex on 2026-12-01.**
This completes Task 3, not M2 or the full port. Durable catalog, LOCAL and the
aggregate edge byte budgets remain M2 work; queues belong to M3. The
`Idempotency-Key` refusal was removed for `:invoke`; `:enqueue`, LOCAL/DEPLOYMENT
and other unavailable module operations still refuse explicitly.

## Source semantics

Pinned Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Read directly:
`IdempotencyStore.java`, `IdempotencyStoreTest`, `IdempotencyKeyBudgetTest`,
`IdempotencyKeyLifetimeTest`, `IdempotencyOutlivesExecutionTest`,
`IdempotentRetentionContractTest`, `ExecutionFixtures`, `ExecutionRecord`,
`ExecutionStore`, `ExecutionLifecycle`, `OutcomeWeigher`,
`InvocationExecutionFactory`, `InvocationEnqueueSupport`,
`ReactiveInvocationCoordinator`, `InvocationController`,
`InvocationResponseMapper` and `ExecutionStoreProperties`.

- Four binding states: pending (claim token), published (execution id),
  abandoned (execution id), terminal (execution id). Pending/published/
  abandoned retention is `max_lifetime` from their transition; terminal
  retention is `ttl` from the first successful terminal transition. Repeated
  terminal transitions and reads do not restart it.
- Expired bindings are logically absent on every operation before maintenance.
  `sweep` releases untouched expired slots; it scans the bounded map, so there
  is no expiry index or per-key timer. Snapshot and Prometheus reads never
  sweep.
- Only an explicitly abandoned binding with the matching execution id is
  reclaimable. A published binding whose record or outcome is absent is **not**
  proof of abandonment. A terminal binding is the tombstone when the outcome
  payload is evicted or declined.
- Stale claim tokens cannot publish or release a newer claim. A stale execution
  id cannot terminalise or reclaim a binding rebound to a newer execution.
- `max_keys` bounds entries, not state changes: one slot per binding for its
  whole life. Existing lookup precedes capacity, so saturation rejects only new
  keys and still serves live/terminal replays. Admission failure or caller
  cancellation before publication abandons the fenced pending claim; a
  published-then-abandoned admission is explicitly reclaimable.
- `clear` releases every observed slot and does not close the store. Shutdown
  clears the store after closed admission.

### D11 identity correction

Identity is `(functionName, key)`, not Java's `functionName + ":" + key`. The
tuple deliberately corrects Java's delimiter collision: `("a:b", "c")` and
`("a", "b:c")` remain distinct, as required by the approved unambiguous
per-function identity. This is a compatibility correction, not a property Java
already has. No payload comparison, key normalization or SDK change is
introduced.

Java follow-up: [issue #292](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/292),
filed on 2026-12-02 after executing the unchanged Java store and properties with
Caffeine 3.3.1. The second colliding pair observed `PENDING` before publication
and `EXISTING,execution-of-a:b` afterwards; a noncolliding pair returned `CLAIMED`.
Three no-op Micrometer stand-ins replaced meter registration only. This is a
store-level reproduction, not Java HTTP/SDK or production-incident evidence.
The checked default-branch store blob matched the pinned source.

### HTTP behavior

- `Idempotency-Key` blank (Java `isBlank`) is unkeyed. Nonblank values are
  preserved byte-for-byte via Latin-1 header decoding; NBSP, U+2007 and U+202F
  are not blank (Java excludes them), and repeated header values join with a
  comma and no spaces, matching Spring's String binding.
- Existing-key lookup precedes fresh input estimation and execution admission:
  a replay does not consume another execution/input quota and does not
  re-estimate the replacement payload. Fresh input is validated only for a new
  claim.
- A pending duplicate waits at most the **function** timeout, not the caller's
  `X-Timeout-Ms`, then returns 409 `IDEMPOTENCY_KEY_IN_USE` with the pinned
  message `Idempotency key is still claimed by another request`. The caller's
  timeout only bounds its later result wait.
- A keyed execution shares one execution id and one immutable
  `Arc<TerminalAnswer>` among all waiters and the archived outcome. Live,
  settled and gone replays all consume the bounded waiter quota; a caller
  timeout/disconnect drops only its own waiter channel. A timed-out replay does
  not cancel the shared execution, its key, its retries or its outcome.
- A terminal keyed outcome retains the full output, status, headers and
  encoding for `ttl` (Java default 300000 ms). Keyless synchronous outcomes stay
  compact with the separate `sync_ttl` (30000 ms). Raw numeric JSON is preserved
  exactly. The archived/replay view maps a callback status 0 (and absent status)
  to null; the first caller still receives 0.
- Byte eviction or an outcome whose conservative weight exceeds the budget
  leaves the terminal key binding: replay returns 410 with an empty body and
  `X-Execution-Id`, GET returns 404, and nothing is redispatched.
- A completed live record retained only to own an undrained transport is never
  returned as a live replay; lookup consults the archived outcome first, then
  excludes completed records.
- Settlement is centralized: callback, HTTP transport, retry refusal, function
  deletion retirement and administrative expiry all publish the terminal key,
  archive the outcome and release the logical execution under the same
  invocation lock. The key tombstone and outcome visibility are one atomic
  step. The key and outcome deadlines use one captured monotonic settlement
  instant.

## Configuration and observability

- `Config::ttl_ms` (default 300000) is the keyed-outcome/key terminal retention;
  `Config::sync_outcome_ttl_ms` (default 30000) remains keyless only;
  `Config::max_keys` (default 100000) bounds key slots. `max_lifetime_ms`
  supplies pending/published/abandoned retention.
- Java `ExecutionStoreProperties` normalization is applied: a sync TTL longer
  than `ttl` is reduced to `ttl`.
- CLI flags `--nanofaas.execution-store.ttl` and `--nanofaas.execution-store.max-keys` are validated and included in
  `--dump-config`. Full Spring environment binding remains Task 5.
- Management metrics: `idempotency_keys_held` (gauge) and
  `idempotency_key_budget_rejections_total` (unlabeled counter, Micrometer's
  Prometheus counter suffix). Neither carries a key or execution-id label.
  Metrics scrapes are observation-only and never run the sweep.

## Implemented interface

New `crates/control-plane/src/idempotency.rs`, declared `pub(crate) mod
idempotency` in `src/lib.rs`. The store has `new(max_lifetime, terminal_ttl,
max_keys)` and mutable methods `acquire_or_get`, `claim_if_matches`,
`publish_claim`, `abandon_claim`, `mark_reclaimable`, `mark_terminal`, `sweep`,
`clear`, plus pure `occupied`/`rejections`. It has no internal synchronisation:
`InvocationInner` owns it under the existing invocation mutex, so lookup,
capacity reservation and insertion are atomic and no lock is held across an
await.

The HTTP integration lives in `src/api.rs`, `src/invocation.rs`,
`src/config.rs`, `src/main.rs`, `src/state.rs`, `src/management.rs` and
`src/openapi/core.json`. The keyed lookup uses a `Notify` wake registered before
each recheck; publication, terminal settlement, expiry and shutdown wake pending
lookups. Closed waiter channels are pruned on replay subscription, so sequential
timed-out replays cannot accumulate beyond the waiter quota.

## Tests actually run

All local; no VM, remote application execution or Java runtime. The local
toolchain was activated from the untracked `.local/toolchain-env.sh`.

- `cargo test -p nanofaas-control-plane --offline --lib`: **55 passed**,
  including 23 store unit tests, 3 Codex store review tests, 4 Codex
  idempotency lifecycle regressions (publication wake, bounded closed waiter
  channels, pending function-deadline before waiter reservation, read-only
  metrics scrape), and the pre-existing retry/callback ownership tests.
- `cargo test -p nanofaas-control-plane --offline --test idempotency`:
  **12 passed**. Covers exact key capacity and replay at saturation; concurrent
  distinct-key cap; rejected-input and waiter-quota claim abandonment; live
  binding outliving terminal TTL and replay after TTL; caller timeout/disconnect
  isolation; callback full-answer retention and archived status-0 normalization;
  retry then keyed replay without a third dispatch; deletion/recreation keeping
  the retained key; background expiry without requests or scrapes; blank
  unkeyed header and keyed nonblank header; shutdown releasing keys, waiters,
  executions and outcomes.
- `cargo test -p nanofaas-control-plane --offline --test
  idempotency_ownership_review`: **13 Codex HTTP regressions passed** (8
  concurrent waiters sharing one execution, raw precise payload replay, caller
  50 ms timeout preserving the shared execution, D11 colon collision, byte
  evicted 410/GET 404/no redispatch, replay not re-estimating replacement input,
  callback eviction while the transport is held, callback full payload with
  archived zero status, function recreation, non-ASCII keys, repeated headers,
  settled/gone waiter capacity).
- `cargo test -p nanofaas-control-plane --offline --test external_contract`:
  **1 passed**; the original 40 fixtures are unchanged, and the two idempotency
  deviations now select their Java 200 expectations. The empty-key case follows
  Java's unkeyed path.
- `cargo test -p nanofaas-control-plane --offline --test lifecycle_capacity`:
  **20 passed**, including the updated s7 capability expectations.
- `cargo test -p nanofaas-control-plane --offline --test openapi_routes
  --test observability --test response_whitespace_review`: **13 passed**
  (OpenAPI baseline 0.24.0, Rust increment 3b, config dump flags, metrics, and unmarked decoding
  including an explicit absent-Content-Type base64 regression).
- `cargo test --workspace --locked --offline --no-fail-fast`: **passed**,
  with **177 control-plane, 54 CLI and 39 xtask tests passed**; the two
  explicitly ignored CLI real-process tests passed separately.
- `cargo fmt --all -- --check`: clean.
- `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`:
  clean.

Independent review reproduced and fixed two production defects: pending callers
were not notified when a claim became a live execution, and sequential timed-out
replays retained closed oneshot channels. Both failed before the fixes and passed
afterward. Four private review tests also verify the pending function deadline
before waiter admission and read-only Prometheus output, including the rejection
counter, without racing a background timer.

The batch regression runs five cycles of eight distinct keys, four simultaneous
callers per key: **160 responses, 40 physical dispatches**, with keys, outcomes,
live records, execution reservations, input bytes and waiters returning to zero
between cycles. Each cycle has a fresh gated upstream: the shared test harness's
watch gate is single-use. Reusing that gate caused an initial test failure, not a
production failure. This is a lifecycle test, not a footprint benchmark.

The existing fake-upstream default remains unchanged. Five new JSON fixtures now
explicitly declare `Content-Type: application/json`; their original omissions
legitimately selected base64 decoding. The separate absent-Content-Type regression
is retained. OpenAPI keeps the pinned API version 0.24.0 and identifies this Rust
increment in `x-nanofaas-m2`, without inventing an upstream release.

Independent real-process checks passed: HTTPS certificate verification (three
cases), unchanged Rust SDK (three), CLI/server/upstream (two), and unchanged
Python SDK with callbacks, retries and idempotent replay (three: selected HTTP
200/404/500, callback 204 on attempt 2, two physical dispatches, no dispatch on
replay). Python replay preserves full status/output/headers/encoding despite a
replacement input. Reproduce the keyed Python check with:

```bash
python3 scripts/check_sdk_python_local.py \
  --server-binary target/debug/nanofaas-control-plane \
  --python .local/sdk-python-probe/.venv/bin/python \
  --sdk-root ../nanofaas/sdks/python --callbacks --retries --idempotency
```

Metadata composition passed its runtime test plus three OpenAPI checks. The
inventory validator passed 52 tests, covering 40 original fixtures, 15 M2
scenarios and 72 configuration keys. All 262 tracked SDK hashes remain unchanged.
Local evidence is kept in `.local/m2-task3-*-independent.txt`,
`.local/m2-task3-independent-green.txt` and `.local/m2-task3-real-integration.txt`;
raw machine-specific logs are not committed.

## Changed files

- Production: `crates/control-plane/src/idempotency.rs` (rejection counter,
  temporary `dead_code` allowance removed), `src/lib.rs`, `src/config.rs`,
  `src/main.rs`, `src/state.rs`, `src/invocation.rs`, `src/api.rs`,
  `src/management.rs`, `src/openapi/core.json`.
- Tests: new `tests/idempotency.rs`; updated `tests/external_contract.rs`,
  `tests/lifecycle_capacity.rs`,
  `tests/observability.rs`, `tests/openapi_routes.rs`,
  `tests/response_whitespace_review.rs`.
- Docs: `README.md`, `docs/ROADMAP.md`, `docs/testing/server-progress.md`,
  `docs/testing/cli-progress.md`, this file.
- Codex authored the independent HTTP/private regressions and the keyed Python
  SDK probe, reviewed the implementation, corrected fixture assumptions and
  timing-dependent tests, and ran the acceptance checks above.

## Limits

- No Java runtime execution is claimed. The real SDK, CLI and TLS checks above
  ran locally against Rust.
- M2 still needs durable catalog, LOCAL and aggregate edge byte budgets.
  Queues remain M3; provider execution remains M4.
- Keyed outcomes retain full payloads; retained key bytes are bounded by count
  (`max_keys`) but not separately by bytes. Edge-profile key/header byte limits
  remain a later explicit decision; `compat` does not gain a stricter public key
  contract.
- Pruning closed waiters bounds sequential churn on one execution; aggregate
  retained channels and vector capacity across executions still need Task 5
  byte accounting. Active waiter counters are not an allocator measurement.
- The separately allocated HTTP response buffer is not claimed as part of the
  retained-heap bound; Task 5 will budget delivery bytes.
- No new dependency and no `Cargo.lock` change. No footprint claim is made.
