# M3 first usable async-queue delivery — progress evidence

Date: 2026-12-03. Entry accepted before D18: `77be4b8`; updated on the reviewed
branch at `233ec97` with the DIRECT retry-refusal compatibility fix. This is
implementation evidence, not M2/M3 closure and not a full Java HTTP parity
claim. SDKs and the pinned Java tree were not modified.

## Delivered surface

- `async-queue` is a real Cargo feature (`default = []`, no dependencies). The
  scheduler, pending store, engine and worker modules compile under
  `cfg(any(test, feature = "async-queue"))`; `src/queue.rs` is feature-gated.
- `POST /v1/functions/{name}:enqueue` admits into one engine and returns the
  Java async envelope: 202 with `{"executionId","status":"queued",...}` on a
  fresh or live admission, 202 with the archived terminal envelope on a
  settled replay, 410 + `X-Execution-Id` for an evicted outcome, 409 for a busy
  key, 429 for queue/quota saturation, 500 INTERNAL_ERROR for the initial
  queued-reader refusal, and 501 when async is disabled. No response waiter is
  reserved and no `X-Execution-Id` header is invented on accepted responses.
- Synchronous `:invoke` uses the engine when the admission profile is
  `FUNCTION_QUEUE`; keyless sync remains a compact short-TTL archive while
  keyed sync and unkeyed async retain the full long-TTL archive. The core
  no-feature direct path is unchanged.
- One engine (`PerFunction`, global pending backstop 10,000), one owned worker,
  one bounded per-execution coordinator. The ticket payload carries the queued
  input reader, an ownership clone and the coordinator grant sender. `submit`
  opens the physical reader under the record monitor before releasing the
  queued reader, then sends the lease, physical reader and ownership clone.
  Every buffered grant owns a counted reader; the channel capacity is the
  existing `max_input_references`. Admission enqueues the ticket before
  spawning its coordinator, so a refused admission leaves no spawned task; the
  ticket bridges admission-to-submit, each grant bridges submit-to-drain, and
  the coordinator's ownership clone covers the gaps between attempts.
- Retries are prepared under the record monitor, retained there, and published
  outside it with their `not_before` instant. A refusal concludes with the
  triggering answer (no invented capacity error). D18's retain-failure path
  also concludes with the preceding answer. Terminal settlement removes
  pending retry tickets before the old transport drains, reclaiming the
  per-function queue slot. Retired generations are fenced: a delayed delete
  notification removes only inactive-generation tickets and keeps a
  replacement generation's cap and work.
- With the async feature compiled, the artifact owns the engine
  `RetryScheduler` even when the admission profile is `DIRECT` or
  `SYNC_QUEUE` without its gateway. Retry publication is refused for those
  profiles exactly as Java's `EngineInvocationEnqueuer` refuses it, so a
  retryable failure concludes with the triggering answer after one physical
  call. The initial synchronous invocation still falls back to direct dispatch
  (`ReactiveInvocationCoordinator.admitLocally`). The no-feature core keeps its
  accepted direct retry scheduler.
- Configuration: Java `AdmissionProfile` parsing (trim chars <= U+0020,
  Locale.ROOT uppercase, `-`→`_`), blank profile derives the strategy default
  (`FUNCTION_QUEUE` for the async-only artifact), `Boolean.parseBoolean(trim)`
  for async-enabled, blank inherits the profile default, the untrimmed
  initial-strategy value must name the registered `per-function` strategy, and
  canonical `NANOFAAS_INVOCATION_ASYNCENABLED` wins over the hyphenated alias.
  `DIRECT` + explicit async=true refuses fresh enqueue with 429 while replays
  are served; `SYNC_QUEUE` without its gateway is accepted, sync remains the
  accepted direct path, and both profiles refuse retry publication as Java
  does.
- OpenAPI: the pinned async fragment is converted to JSON and composed by the
  existing build-time composer. It removes the core 501, adds 202/429/500 and
  `EnqueueResponse`; core remains 501 and async+build-metadata compose together.
- Management exposes engine pending/claimed/submitting/delayed gauges.

## Checks actually run

All commands used the local locked/offline toolchain; no VM, remote application
test, image publish or infrastructure change.

- `cargo test --workspace --locked --offline --no-fail-fast` — passed (core
  workspace).
- `cargo test -p nanofaas-control-plane --features async-queue --locked
  --offline --tests --no-fail-fast` — passed, including 24 real-HTTP async
  tests in `tests/m3_async_queue.rs` and the root review tests
  (`m3_async_root_review`, `state::async_state_root_review`,
  `scheduler_engine_root_review`, `async_queue_root_review`).
- `cargo test -p nanofaas-control-plane --features async-queue,build-metadata
  --locked --offline --tests --no-fail-fast` — passed.
- `cargo clippy --workspace --all-targets --locked --offline -- -D warnings` —
  passed.
- `cargo clippy -p nanofaas-control-plane --all-targets --features
  async-queue --locked --offline -- -D warnings` — passed.
- `cargo clippy -p nanofaas-control-plane --all-targets --features
  async-queue,build-metadata --locked --offline -- -D warnings` — passed.
- `cargo fmt --all -- --check` — passed.
- Prior-delivery SDK hash check (not rerun in this update; SDKs and the Java
  tree were untouched): `python3 -I .local/check_sdk_hashes.py
  .local/sdk-before.json ../nanofaas` — `checked=262 changed=0 missing=0`.
  Final SDK/catalog/process probes remain root-owned.

Behavioral coverage includes: unkeyed async 202/full GET/no waiter/long TTL;
core and disabled 501; keyed fresh/live/settled/gone; no `X-Execution-Id`; no
`X-Timeout-Ms` binding on enqueue; quota 429; DIRECT fresh 429 and settled
replay 202; queueSize=1 backstop; cap1 initial 500 + rollback; cap2 physical
warm refusal; cap3 callback retry after backoff; cap3 held-physical warm retry
refusal; cap4 overlapping physical readers; D18 forced-state unit test;
DELETE → FUNCTION_REMOVED for a pending ticket; administrative expiry of a
dispatched queued attempt; shutdown drain; served OpenAPI overlay; env alias,
profile and strategy parsing. Real-HTTP regressions cover both `DIRECT` and
gateway-less `SYNC_QUEUE`: a retryable transport failure makes one physical
call and returns the preceding terminal error without cold metadata, and a
callback-prepared retry is refused immediately while the held physical attempt
keeps its input bytes until it drains.

## Remaining scope and validation limits

- No sync-queue module, provider modules or public runtime-config are
  delivered. `SYNC_QUEUE` is recognized but has no gateway in this artifact.
- This build never sets a queue deadline, so the engine `expired` callout is
  implemented but unreachable; administrative expiry owns stuck executions.
- Under the feature, `DIRECT` and gateway-less `SYNC_QUEUE` keep the initial
  direct dispatch but refuse retry publication, matching Java's
  `EngineInvocationEnqueuer`. They no longer retain the core direct retry
  scheduler; that scheduler remains only in the no-feature artifact. The
  async and `FUNCTION_QUEUE` paths use the engine.
- D18's retry-retain failure is not merely defensive: it is HTTP-reachable.
  Root `.local/check_async_integration_root.py --case d18` on intermediate SHA
  `5eebd4c52d552688cef667d81b492f1a9e34b7ba0a66db8d1ae2cfedb6412ea8` drove
  cap 3, `maxRetries=4`, the old physical attempt held, and two unspecified
  error callbacks while the first retry was pending; the terminal answer was
  the preceding `SECOND_ERROR` 503 and the input stayed retained until the
  physical drain. The source/Java component proof is recorded in
  `docs/reviews/2026-12-02-retry-input-preparation.md`; no full Java HTTP
  parity is claimed. The Rust queued path is also covered by a forced-state
  unit test.
- No global physical-task or RSS bound is claimed (D15). One coordinator per
  execution is not a global physical-task bound; logical quota releases before
  physical drain. Queue idle overhead was not measured in this delivery.
- The async route tests use the real Axum router and engine worker, but the
  pinned Java probe evidence remains source-tagged with documented stand-ins;
  no full Java HTTP/controller/expiry parity is claimed.

## Artifact hashes (SHA-256)

- `crates/control-plane/src/openapi/async-queue.json`:
  `30653e0b44579ff2ec9f197397ebd458a2e6a1c94405c82292d768a2362f18ac`
- `crates/control-plane/src/queue.rs`:
  `f559e854b8fa0da82edb686405e78ed8c711220ec130bfc20b692640575158e7`
- `crates/control-plane/tests/m3_async_queue.rs`:
  `078e5fbbf0c5a158718b354957ccb790dc35ba38b239b2b520cce3c96ef6cade`
- `docs/superpowers/plans/2026-12-02-async-queue-integration.md`:
  `4c086368e4c5cd3846a47b038ba78faa62e5ae11a11895b0c66d91aeeae385df`

Reproduction: run the commands above from the repository root with
`.local/toolchain-env.sh` sourced by the caller. Do not run
`--all-features`; unimplemented modules remain unbuildable.

## Independent acceptance, 2026-12-03

Codex accepts the usable async HTTP/ownership increment after source review and
actual local checks: **779 core tests, 718 async tests, 14 composed OpenAPI/metadata
tests, 2 CLI process tests**, three Clippy profiles and formatting. The frozen
async binary passed **11 independent HTTP process cases** and **99 configuration
checks**. Core integration passed three HTTPS cases, two TLS/deadline/socket-drain
cases, three Rust SDK cases and three Python SDK cases with retries, callbacks and
idempotency. Catalog checks included 16 acknowledged registrations surviving an
abrupt restart. All **262 SDK files remain unchanged**. Source hashes matched
before and after this verification. See the [machine-readable evidence](m3-async-queue-verification.json)
and [independent review](../reviews/2026-12-03-async-queue-root-review.md).

Root additionally removed queue-only maintenance allocation from the no-feature
core and simplified an identical-branch test helper before the final checks.
No new dependency or public policy was introduced. The process probe is preserved
in `scripts/check_async_queue_local.py`; its RSS values are debug checkpoints,
not sampled peaks or a release/edge benchmark.

This accepts a usable increment, **not Task 4 metric parity or M3 closure**. The
next queue work completes per-function/path observability, followed by the sync
gateway and the remaining M3 modules.
