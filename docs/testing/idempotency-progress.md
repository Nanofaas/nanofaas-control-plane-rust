# M2 Task 3a bounded idempotency binding store

Status: Task 3a independently accepted by Codex on 2026-12-01. Task 3b
(HTTP integration, configuration, metrics and OpenAPI) is pending. This is
**not** acceptance of Task 3 or of M2.
`Idempotency-Key` is still refused with the 501 capability response in
`src/api.rs`; no HTTP 409/410/429 behaviour or idempotency metric is claimed by
this increment.

## Source semantics

Pinned Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Read directly:
`IdempotencyStore.java`, `IdempotencyStoreTest`, `IdempotencyKeyBudgetTest`,
`IdempotencyKeyLifetimeTest`, `IdempotencyOutlivesExecutionTest`,
`IdempotentRetentionContractTest`, `ExecutionFixtures`,
`InvocationExecutionFactory`, `InvocationEnqueueSupport` and
`ExecutionStoreProperties`.

- Four binding states: pending (claim token), published (execution id),
  abandoned (execution id), terminal (execution id).
- Retention: pending, published and abandoned live for `max_lifetime` from the
  transition that created that state. Terminal retention is `terminal_ttl`
  from the **first** successful terminal transition, not from publication.
  Repeated terminal transitions and reads do not restart it.
- An expired binding is logically absent on every operation even before
  maintenance. Explicit `sweep` releases the slots of expired entries nobody
  touched; it scans the bounded map, so there is no expiry index or timer
  queue. Reads never sweep.
- Only an explicitly abandoned binding with the matching execution id is
  reclaimable. A published binding whose record or outcome is absent is **not**
  proof of abandonment. A terminal binding is the outcome-independent
  tombstone; reclaim never applies to it.
- Stale claim tokens cannot publish or release a newer claim. A stale execution
  id cannot terminalise or reclaim a binding rebound to a newer execution.
- Capacity is `max_keys` entries. The existing-entry lookup happens before the
  capacity check, so saturation rejects only new keys and still serves replays.
  An entry owns exactly one slot across all its transitions; insertion and the
  count are atomic under the caller's mutex, so no atomic framework is needed.
  `clear` releases every observed slot and does not close the store.
- No payload hash/equality requirement, no additional public key-length limit,
  and non-blank key contents are preserved exactly (spaces, case and NBSP are
  distinct).

### Identity compatibility correction (D11)

The store identity is the pair `(functionName, key)`. Java composes
`functionName + ":" + key`, which collides `("a:b", "c")` with `("a", "b:c")`.
The tuple is a deliberate correction required by the approved unambiguous
per-function identity/isolation contract, not a property already present in
Java. The HTTP proof of the correction belongs to Task 3b.

## Implemented interface

New `crates/control-plane/src/idempotency.rs`, declared as
`pub(crate) mod idempotency` in `src/lib.rs`. The module is internal because
Task 3b places it under `InvocationShared`'s existing lock; the temporary
module-scope `allow(dead_code)` and the `lib.rs` note must be removed then.

`IdempotencyStore::new(max_lifetime, terminal_ttl, max_keys)` rejects zero
limits. The mutable API is:

- `acquire_or_get(function, key, now)` → `Claimed { token }`,
  `Existing { execution_id, terminal }`, `Pending`, `BudgetExhausted`.
- `claim_if_matches(function, key, expected_execution_id, now)` → the same
  result set plus `Missing`; it reclaims only an abandoned matching binding.
- `publish_claim(function, key, token, execution_id, now)` → `Result<(),
  ClaimPublishError>`; a stale token is refused without touching a newer claim.
- `abandon_claim(function, key, token, now)` → `bool`; only the current pending
  claim is removed and its slot released.
- `mark_reclaimable(function, key, expected_execution_id, now)` → `bool`; only
  a published matching binding moves to abandoned.
- `mark_terminal(function, key, expected_execution_id, now)` → `bool`; only a
  published matching binding moves to terminal. Idempotent.
- `sweep(now)` → number of slots released by explicit maintenance.
- `clear()` and `occupied()`; the latter is a pure read that never sweeps.

Expiry deadlines use `Instant::checked_add`; an unrepresentable deadline is
`None` (effectively never) and the count cap still bounds storage. The claim
token counter is monotonic and is not reset by `clear`, so old tokens cannot
match a post-clear claim.

Java's `isBlank` header handling is deliberately **not** implemented inside the
store: blank-to-unkeyed belongs to HTTP integration in 3b, and the store must
not trim arbitrary key contents.

The Codex-owned independent store review is included as a private test module
via `#[cfg(test)] #[path = "../tests/support/idempotency_review.rs"] mod
independent_review;`. Only whitespace formatting was applied to that support
file; its assertions were not changed.

## Tests actually run

All local; no VM, remote application execution or Java runtime. The local
toolchain was activated from the untracked `.local/toolchain-env.sh`.

1. The pre-implementation focused check failed with unresolved store types
   (a compilation failure, not a failing behavioural assertion).
2. `cargo test -p nanofaas-control-plane --offline --lib idempotency`:
   **26 passed** — 23 store unit tests plus 3 Codex independent review tests.
3. `cargo test -p nanofaas-control-plane --offline --lib`: **51 passed**
   (25 pre-existing library tests plus the 26 above).
4. `cargo fmt --all -- --check`: clean.
5. `cargo clippy -p nanofaas-control-plane --all-targets --locked --offline --
   -D warnings`: clean.

Covered by the 23 unit tests: the pending→published→terminal sequence; terminal
ignoring pending/abandoned; terminal ttl starting once at completion; published
lifetime being `max_lifetime` rather than the terminal ttl; pending, published
and abandoned retention starting at their own transitions; exact-cap
saturation with replay of live and terminal bindings; the delimiter-collision
pair staying distinct; stale publish/abandon tokens; stale execution ids for
terminal/reclaim; published bindings not reclaimable without explicit
abandonment; in-place reclaim with one slot; `Missing`; logical expiry before
sweep with a fresh claim and late old operations; late abandon of an expired
claim; untouched expiry released only by `sweep`; read-only `occupied`;
outcome-independent terminal tombstone; `clear` reopening the budget; checked
deadline overflow; zero-limit rejection; and two multithread caller-`Mutex`
tests (one owner for a shared key, exact cap for distinct keys). Instants are
explicit and deterministic; no test uses a sleep as proof of ordering.

The three Codex review tests additionally pin token non-reuse across `clear`,
per-transition retention windows with equality expiry, and exact key contents
(`" key "`, `"KEY"`, `key\u{a0}`) remaining distinct.

## Integration hooks required for Task 3b

1. **Configuration.** Add the terminal retention (`ttl`, Java default 5 min)
   and `max_keys` (Java default 100 000) to `Config`, validating positivity.
   Existing `max_lifetime_ms` supplies pending/published/abandoned retention.
   Do not substitute `sync_outcome_ttl_ms` (30 s) for keyed terminal retention.
2. **Ownership.** Add the store to `InvocationInner` (or an equivalent field
   read under `InvocationShared::lock_inner`) and call every method while
   holding that same guard, passing one `Instant::now()` per operation. The
   existing lookup + capacity + insertion then becomes atomic without another
   lock.
3. **Admission.** Call `acquire_or_get` before dispatch:
   `Claimed` → create the record, run the admission action, then
   `publish_claim`; on admission failure `abandon_claim`; if the admission was
   published and then explicitly given up, `mark_reclaimable`. `Pending` → wait
   at most the function's `timeoutMs`, then map to 409
   `IDEMPOTENCY_KEY_IN_USE` (not an immediate 409). `BudgetExhausted` → 429
   before dispatch. `Existing` → replay path. `Missing` from
   `claim_if_matches` → park and re-read; never mint an execution on the
   strength of an absent record/outcome.
4. **Replay and terminal.** `Existing` live → wait on the shared execution.
   `Existing` terminal with an archived outcome → serve it without a new
   dispatch. `Existing` terminal with the outcome byte-evicted → 410 with an
   empty body and the completed `X-Execution-Id`, sync and async. The terminal
   transition calls `mark_terminal` with the expected execution id under the
   same lock; repeats are safe. A late settle from a replaced execution must
   not terminalise the newer binding.
5. **Maintenance.** Call `sweep(Instant::now())` from the existing 500 ms
   maintenance path (`InvocationShared::sweep_now`, driven by
   `AppState::start_background`) and `clear()` during shutdown/drain. Expired
   entries are already logically absent before the sweep; the sweep only
   returns slots of entries no request touched.
6. **Metrics.** Expose `occupied()` as the unlabeled `idempotency_keys_held`
   gauge. The unlabeled `idempotency_key_budget_rejections` counter is not part
   of 3a; 3b adds it at the budget-exhausted mapping (or in the store) with no
   key or execution-id labels.
7. **HTTP/OpenAPI.** Apply Java `isBlank` at the HTTP layer (blank header =
   unkeyed) and preserve all non-blank contents exactly; introduce no stricter
   public key limit in `compat`. Update OpenAPI for 409/410/429, remove the 501
   idempotency refusal and reselect fixtures/expectations only after the HTTP
   tests pass.
8. **Tests.** The store is `pub(crate)`. Task 3b's HTTP tests exercise it
   through the server; a direct external store test would require a deliberate
   decision to promote the module or expose a test surface.

## Limits

- No HTTP integration, config keys, metrics, OpenAPI or capability removal in
  this increment; `Idempotency-Key` still returns 501. No HTTP 410/409/429
  evidence is claimed.
- `max_keys` bounds entries; retained key bytes are not separately bounded
  here. The plan requires explicit edge-profile key/header byte accounting
  before edge acceptance; `compat` must not silently gain a stricter key
  contract.
- Remove the temporary `allow(dead_code)` in 3b; keep the store internal.
- The Codex-owned `tests/idempotency_ownership_review.rs` is a Task 3b HTTP
  acceptance file. Clippy compiled it as an all-targets test, but it was not
  run: it exercises keyed HTTP behaviour and is expected to fail while the 501
  refusal remains. No HTTP result is claimed from it here.
- No Java runtime execution, no SDK changes and no dependency changes
  (`Cargo.lock` unchanged).

Codex independently ran all 26 store tests against the actual source, then
the Cargo library subset (26 passed), formatting and all-target Clippy. The
seven independent HTTP acceptance tests fail against the current 501 refusal
and remain work in progress for 3b; they are not passing store evidence.
