# M2 core completion implementation plan

> **For agentic workers:** use `superpowers:executing-plans` for bounded assignments. DeepSeek through Claude Code implements with explicit `--effort xhigh`; Codex reviews and verifies independently. The user's delegated continuous execution remains in force: milestone transitions do not require routine confirmation.

**Goal:** remove the core's experimental capability refusals through independently verified increments, without losing bounded ownership or changing SDKs.

**Architecture:** extend the accepted M1 ownership model. Logical invocation completion, physical transport drain, retry eligibility, caller waiting, outcome retention and idempotency bindings have distinct lifetimes. Keep one coherent terminal transition; do not copy the Java class hierarchy or add a general plugin framework.

**Tech Stack:** existing Rust/Cargo/Tokio/Axum/Serde workspace; local Python harness; JSON catalog with atomic filesystem replacement. New dependencies need a concrete implementation need and a core footprint comparison.

**Spec:** [approved port design](../specs/2026-12-01-rust-port-design.md).

**Entry gate:** M1 lifecycle, composition and absolute measured feasibility are accepted; the strict nominal-rate limitation remains documented in the M1 baseline. Task 1 source contracts have passed independent review. Delegate one bounded runtime increment at a time; concrete internal interfaces below the HTTP boundary are assigned from the accepted code when each task begins.

## Global constraints

- Java reference `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; SDKs and Java checkout remain read-only. Add hashes for newly used Java oracles to the contract manifest.
- D10 is permanent: response JSON header keys lowercase, values unchanged. Keep Java fixture expectations intact and select their original expectations as each capability becomes implemented.
- All execution tests local; no VM or remote application testing. Unavailable provider runtimes are limitations, never successful tests.
- No default optional modules. Queues and providers remain separate milestones; internal retry scheduling does not enable public enqueue.
- Retain real HTTPS support and certificate verification. Memory budgets remain evidence-based, not arbitrary MiB release gates.
- Elapsed deadlines and retention use monotonic clocks; public timestamps use wall time. Neither a metrics scrape nor a test assertion may secretly perform the maintenance it claims to observe.

## Review focus

1. Callback/HTTP/timeout races may select one logical result but must not release a still-running physical transport twice or early: Task 2.
2. A completed outcome evicted for byte pressure must leave its idempotency binding; replay returns 410 rather than invoking again: Task 3.
3. A short caller budget or disconnected caller must not cancel a shared invocation or an eligible retry: Tasks 2–3.
4. Crash or I/O failure during catalog mutation must not acknowledge an unpersisted mutation or erase the previous valid catalog: Task 4.
5. Function deletion/recreation, shutdown and expiry must not attach old attempts, callbacks or resource releases to a new generation: Tasks 2–4.

## Task 1 — Freeze the additional core contracts

This read-only source analysis and fixture preparation may overlap the M1
nominal benchmark once its harness and smoke are accepted. Runtime changes in
Tasks 2–5 remain gated on M1 acceptance; no compilation or load tests should
compete with the footprint run.

**Files:** `tests/contracts/manifest.json`, `tests/contracts/core-external.json`, `docs/testing/contract-decisions.md`, new `tests/contracts/m2-scenarios.json` if multistep inventory needs a separate file. Keep executable multistep scenarios in named integration tests, not a fictional single-request fixture.

**Sources:** `AttemptCoordinatorTest`, `RetryBackoffTest`, `RetryBackoffIntegrationTest`, `ExecutionCompletionHandlerTest`, `IdempotencyStoreTest`, `IdempotencyKeyBudgetTest`, `IdempotencyKeyLifetimeTest`, `IdempotencyOutlivesExecutionTest`, `FunctionCatalogMutationContractTest`, `FunctionCatalogRestorerTest`, and unchanged `sdks/runtime-contract/`.

- [x] Pin source hashes and read assertions before adding Rust expectations. Record contradictions with OpenAPI explicitly.
- [x] Freeze callback dispatch-attempt parsing: absent, blank, non-positive or unparsable header becomes unspecified in Java; a valid positive attempt fences the completion. Unknown/late/duplicate valid callbacks still return 204. Do not silently tighten this public contract.
- [x] Freeze retry semantics: default 3 additional attempts; marked function-selected HTTP failures are successful invocation envelopes and are not retried. Preserve original execution ID and input across attempts.
- [x] Freeze 409 pending-key, 410 evicted-outcome, key saturation/replay and admission-failure reclamation behavior from the actual controller/admission tests.
- [x] Include dispatch-attempt integer boundaries (`+1`, leading zeros, surrounding whitespace, maximum signed 32-bit value and overflow) from `Integer.parseInt`; positive Rust `u64` parsing alone is not equivalent.
- [x] Inventory recognized core configuration keys, environment spellings and precedence before enabling them; retain explicit diagnostics for unsupported Spring/JVM settings.
- [x] Run the inventory checker and its Python tests; Codex accepts the new oracles before implementations consume them.

Task 1 acceptance: 40 original fixtures unchanged, 15 source-derived scenarios,
72 configuration keys, 108 pinned sources; checker and 52 Python tests passed.
Unit/clock scenarios are explicitly not HTTP execution evidence. Codex corrected
per-variant physical drain sequencing after independent semantic review.

## Task 2 — Attempts, callbacks and bounded retry scheduling

**Files:** `crates/control-plane/src/invocation.rs`, `src/api.rs`, `src/config.rs`, `src/resolve.rs`, `src/state.rs`; introduce `src/retry.rs` for retry timing if separating it keeps invocation logic readable. Tests: new `tests/retry_callback.rs`; preserve M1 lifecycle regressions.

**Interfaces:** existing invoke and execution-status endpoints; `POST /v1/internal/executions/{executionId}:complete`; existing `Config` validation and effective dump. Public enqueue remains unavailable without its module. One invocation owns one immutable canonical input shared by attempts and waiters.

- [x] Add failing tests for default retries, four persistent failures with `maxRetries: 3`, recovery on attempt 2, unchanged execution ID/raw input, and one attempt for marked 429/500.
- [x] Add deterministic timing tests against `RetryBackoff`: defaults initial 100 ms and maximum 2 s; exponential capped base, equal jitter in the upper half of the base, and the later of local eligibility and upstream `Retry-After`. Support delta-seconds and HTTP dates. Test overflow, past hints, and due time equal to maximum lifetime: no new attempt at equality.
- [x] Add race tests: callback versus HTTP, duplicate callback, stale positive attempt header, timeout versus completion, administrative expiry while waiting for retry, shutdown while transport drains. Assert one outcome and exactly-once owner release.
- [x] Implement a single guarded completion transition with attempt/generation checks. Notify waiters outside locks. Capacity follows physical drain, even when a callback has already selected the logical outcome.
- [x] Implement bounded retry waiting owned by already admitted executions. Reacquire physical concurrency for each attempt; preserve retained-input/execution ownership across waits. Never allocate an unbounded retry queue or spawn a second admission per retry.
- [x] Remove only the `retry` and `callback` M1 refusals once tests pass; switch their fixture runner expectations to the preserved Java expectations. Update OpenAPI and capability documentation together.
- [x] Run `cargo test -p nanofaas-control-plane --locked`, focused CLI integration, fmt and clippy. Codex reviews cancellation, physical ownership and callback ambiguity before committing.

### Task 2 delivery increments

Keep the architecture shared, but delegate one reviewable increment at a time:

1. **2a — Completion and callback ownership:** one physical attempt, shared
   terminal state, callback attempt fencing, duplicate/late callback behavior,
   waiter notification and transport-drain races. Keep retry refusal until 2b.
2. **2b — Retry scheduling:** deterministic backoff and Retry-After tests first,
   then bounded retry waits, reacquisition of attempt concurrency and the
   preserved canonical input. Enable retry defaults only after those checks.
3. **2c — Integrated acceptance:** expiry, deletion/recreation, shutdown and
   saturation across callbacks and retries; CLI and unchanged SDK checks,
   OpenAPI updates, resource drain and independent Codex review.

Use a concise handoff between increments. Run one active DeepSeek inference
session at a time on the shared inference endpoint; overlapping long contexts
previously lost cache reuse. Keep explicit xhigh and all application tests local.
Do not treat an increment's green tests as acceptance of the full Task 2.

Task 2a is independently accepted; see [callback evidence](../../testing/callback-progress.md).
Tasks 2b/2c are independently accepted; see [retry evidence](../../testing/retry-progress.md).
Task 3 is next. The core milestone remains incomplete.

## Task 3 — Idempotency and shared waiter ownership

**Files:** new `crates/control-plane/src/idempotency.rs` if needed; `src/invocation.rs`, `src/api.rs`, `src/config.rs`, `src/state.rs`, `src/management.rs`; tests `tests/idempotency.rs`.

**Interfaces:** existing `Idempotency-Key` invocation header, common completion state from Task 2, bounded waiter admissions, and execution outcomes. Key identity is scoped by function using an unambiguous pair; D11 documents the deliberate correction of Java delimiter collisions. Preserve all nonblank key contents.

- [x] Add failing concurrent tests: same key produces one upstream invocation; distinct keys stop at the exact budget; replay of an existing key works at saturation; per-caller timeout/disconnect releases only that waiter.
- [x] Add expiry/eviction tests: live binding lasts the maximum execution lifetime, terminal TTL starts at completion, terminal transition is idempotent, and byte-evicted outcome replay returns 410 with execution ID and no dispatch.
- [x] Add failure-path tests: an abandoned claim is reclaimable, a merely absent live/outcome record is not proof of abandonment, stale releases cannot debit a newer binding, expiry returns capacity without incoming requests or metrics scrapes.
- [x] Implement explicit pending/published/abandoned/terminal binding states with bounded slots and single-owner release. Keep key/tombstone retention independent from result bytes. Bound waiter count using pinned policies; key-byte limits remain the explicit Task 5 work below.
- [x] Share immutable terminal results among waiters; do not clone large payloads for each replay. Keep a waiter timeout separate from shared execution completion.
- [x] Expose real aggregate key occupancy/rejection metrics with Java-compatible names; no key/execution-ID metric labels. Remove the idempotency refusal and update fixture selection/OpenAPI only after tests pass.
- [x] Run server suite, HTTP races on a multithread test runtime where useful, and repeated load/drain with repeated and unique keys. Codex reviews all ownership transitions before committing.

Before edge-profile acceptance, account for retained key bytes as well as key
count: the Java controller has no per-key `@Size` constraint, and a count cap
alone can retain large header strings. Test long keys and many connections;
choose explicit edge limits for key/header bytes and total connection buffers.
Do not silently introduce a stricter public key contract in `compat`.

Task 3a (binding store) is independently accepted: 23 unit tests plus three
independent transition/expiry tests; see [store evidence](../../testing/idempotency-progress.md).
Task 3b is independently accepted: 13 HTTP review regressions, four private
lifecycle reviews, five keyed load/drain cycles, unchanged SDK replay checks and
the full workspace checks. See [acceptance evidence](../../testing/idempotency-progress.md).
No completed-M2 footprint or aggregate delivery-memory bound is claimed.

## Task 4 — Durable catalog and registry mutations

Delivery is split into **4a storage/schema** and **4b registry/API/startup**.
**4a accepted 2026-12-01** after independent review: 24 focused catalog tests,
4 resource regressions, 298 workspace tests passing, syscall tracing of file/
ancestor/parent syncs. See `docs/testing/catalog-progress.md`. 4b accepted after independent review: 324 workspace tests, real restart/failure,
CLI/SDK/TLS and metadata composition checks. Full M2 remains open.
4a implements and independently verifies bounded load, source-compatible recovery
records and atomic publication, without changing startup defaults. 4b owns the
transaction across disk and visible registry state, including caller cancellation,
shutdown and real restart tests. A pre-rename failure leaves the old catalog
intact; a post-rename directory-sync failure is explicitly uncertain and must not
be reported as rollback. The integration must fail closed instead of serving a
silently divergent in-memory registry.

**Files:** new `crates/control-plane/src/catalog.rs`; `src/registry.rs`, `src/state.rs`, `src/api.rs`, `src/config.rs`, `src/main.rs`; tests `tests/catalog_restart.rs`, `tests/catalog_generation.rs` and registry mutation contracts. CLI update behavior is completed against these endpoints separately, not simulated by delete/create.

**Interfaces:** pinned `FunctionCatalogSnapshot` representation and function mutation endpoints from `FunctionController`; existing EXTERNAL registrations plus explicit unsupported-provider handling. Java default catalog path is `build/nanofaas/functions.json`; migration/configuration mapping is documented before changing startup defaults.

- [x] Read and pin `FunctionCatalog`, `FunctionCatalogRestorer`, `FunctionService` and mutation tests. Inventory snapshot schema, pending removal and recovery metadata; do not persist just the public function response if recovery needs more.
- [x] Add failing restart, malformed/unknown-schema, duplicate-entry and interrupted-write tests; forced save failure must leave the previous durable and visible state intact.
- [x] Implement bounded load/validation and write-temp, flush, atomic replacement and parent-directory durability. Run blocking filesystem operations outside the async reactor. Serialise catalog mutations without holding an async request lock across unrelated I/O.
- [x] Implement applicable PATCH/delete reconciliation semantics with generation isolation. Persist pending operations before acknowledging the corresponding transition; provider-specific reconciliation stays in M4 and must be explicitly unavailable here.
- [x] Verify restart recovery, deletion during held invocation, shutdown during save, and repeated mutation bounded memory. Remove mandatory experimental startup only after durable startup and failures are verified; retain an explicit volatile test mode.
- [x] Run real child-process restart tests and the whole server suite. Codex accepts crash/failure evidence, not merely a successful JSON round trip.

## Task 5 — LOCAL, configuration and core acceptance

Bounded deliveries: **5a LOCAL identity dispatch**, **5b configuration and remaining
HTTP compatibility**, **5c aggregate resource ownership and complete-M2 measurements**.
Accepting 5a alone does not establish a complete-core memory bound.

**Files:** dispatch path in `src/invocation.rs` or a small dedicated `src/dispatch.rs`, `src/config.rs`, `src/main.rs`, `src/api.rs`, OpenAPI files introduced by M1; tests `tests/local_dispatch.rs`, process/config tests, untouched SDK compatibility harness outside SDK directories.

**Sources:** pinned `LocalDispatcher` returns the request input directly; it does not load arbitrary Java handlers. Core configuration mapping comes from Task 1.

- [x] Test and implement LOCAL identity dispatch, preserving raw numeric/input semantics, timeout/ownership rules, metadata and terminal status. Remove only its execution-mode refusal; DEPLOYMENT remains tied to a real provider.
- [ ] Implement documented recognized configuration inputs and precedence with fail-fast validation before binding. Actual configuration dump must reflect them. Keep unsupported runtime/JVM settings explicit.
- [ ] Exercise large concurrent upstream responses and slow downstream readers before claiming an edge memory bound. M1 caps each upstream body at 16 MiB and connections at 1024, but execution/waiter ownership ends before serialized HTTP bodies finish draining. Measure the combined buffers, serialization and retained outcomes; define an explicit aggregate output/delivery budget for the edge profile, with ownership released on body completion/drop. Include execution-status reads and shared waiters, not only upstream collection. Preserve documented saturation semantics and report any compatibility change before enabling it in `compat`.
- [ ] Measure early callbacks with held transports and large request metadata/headers. Java logical execution quota releases at settlement; physical input/concurrency remain held. The canonical-input policy charges the input value, while the Rust retained upstream request also contains serialized metadata and headers. Bound actual retained transport bytes and physical task count explicitly in the edge profile; do not present the input policy gauge as full heap accounting or silently change compat quota semantics.
- [ ] Include failed answers retained during retry backoff in the aggregate retained-byte budget. A bound on 264 pending jobs alone can retain hundreds of MiB of error bodies or callback headers at the per-message limits. Measure large failures with long Retry-After hints, terminal callbacks and shutdown; release retained failure bytes when a retry starts, is replaced, is refused or settles. Keep the original error available for Java-compatible retry refusal.
- [ ] Close remaining core HTTP gaps recorded during M1 review, including Retry-After date handling and declared text charset behavior; derive expectations from Java before changes.
- [ ] Run unchanged SDK runtime contracts where their runtimes are available; record unavailable runtimes separately. Verify all tracked SDK hashes remain identical.
- [ ] Rebuild core and core+metadata independently, validate composed OpenAPI, run CLI/server/upstream integration and repeat artifact-based footprint plus keyed/retry drain workloads. Do not compare unlike module selections or Java runs that were never executed.
- [ ] Codex updates the compatibility ledger and roadmap from actual evidence. Remaining queue/provider/module/CLI features retain their own milestone gates; M2 completion is not full-port completion.

Task 5a independently accepted: 336 workspace tests including the final LOCAL
fail-closed regression, real CLI/TLS/unchanged SDK integration and core+metadata
composition. See [LOCAL evidence](../../testing/local-progress.md). Task 5b is
split into header/binding/metadata compatibility (5b1), declared text charset
behavior (5b2), and recognized configuration inputs (5b3). Task 5c remains open.

Task 5b1 independently accepted: 353 workspace tests, 11 focused HTTP/metadata
regressions, real SDK/TLS/CLI and core+metadata verification. Codex corrected
and verified hex-sign, encoding-blank and conversion-error-body regressions.
See [HTTP compatibility evidence](../../testing/http-compatibility-progress.md).

Task 5b2 independently accepted: native UTF-8 plus the minimal JDK malformed
surrogate adaptation, borrowed Content-Type parsing, all 4,503 executed Netty
cases and the independent truncated-prefix probe. Final verification passed
361 workspace tests, real CLI/TLS/unchanged SDK integration and core+metadata
OpenAPI composition. See [charset evidence](../../testing/text-charset-progress.md).
Configuration Task 5b3 and aggregate ownership/measurement Task 5c remain open.
Task 5b3a (startup inputs for the twenty existing mechanisms) is delivered
pending independent acceptance; see
[configuration progress](../../testing/configuration-progress.md).

### Task 5b3 delivery order

Start with **5b3a: startup inputs for existing numeric mechanisms**. Read the
canonical property/environment inventory and preserve flag > environment >
default precedence, validating effective values before bind/catalog access.
Implement the two listener ports, registry path, existing basic/soak metrics
profiles, execution-store max-keys/max-outcomes/max-outcome-bytes, all eleven
already-enforced invocation-capacity limits (excluding max-input-references),
and HTTP response-body size/idle timeout. Canonical CLI property names and the
existing Rust flags share the effective settings. No configured value may be
accepted without taking effect. Keep historical rustM1 inventory fields intact
and publish a separate current mapping table.

The next deliveries cover duration inputs with their actual precision and
normalization, configurable function defaults/global rate limiting, and the
outbound pool policy. Physical-reader limits are coordinated with Task 5c.
Until those mechanisms exist, their explicit inputs remain diagnosed as
unsupported; accepting 5b3a alone does not close configuration or M2. Provider
reconciliation and optional-module settings retain their own milestone gates.

Independent 5b3a review checks cover effective ports/quotas, derived outcome
bytes (not an outcome count cap), nonpositive normalization, explicit byte
budget precedence, arithmetic overflow, invalid lower-priority environment
values overridden by CLI, dump without catalog I/O, and real process ingress
limits. Review the global JSON codec limit as well as the invocation filter:
Java configures both, so registration/callback must not be assumed exempt.

5b3a independently accepted: 17 startup-input and 2 shared
numeric-conversion unit tests, 9 independent real-process/dump tests, the full
workspace suite, clippy, fmt and the 72-key inventory check. The canonical
startup maps ingress onto the existing Rust-only registration bound, so the
global JSON readers are bounded; a programmatic `Config` keeps that field as its
documented historical override. Task 5b3 and 5c remain open; no footprint claim
is made.

Final independent acceptance passed 388 workspace tests, real CLI/TLS/unchanged
SDK integration, metadata composition, fmt/clippy and inventory validation.
See [configuration evidence](../../testing/configuration-progress.md).
Next: 5b3b duration inputs with exact precision; Task 5c remains open.

### Task 5b3b — precise duration inputs

Map the five canonical execution-store/retry duration properties next. Preserve
Spring's simple integer units and ISO duration precision with native Rust
`Duration` for the effective values. Migrate the five internal millisecond
configuration fields; keep existing millisecond CLI flags as aliases. The
experimental configuration dump uses exact `{secs,nanos}` values under the new
duration field names. The local measurement tool must accept both this shape
and the historical M1 millisecond fields, without rerunning the long benchmark.

Use the executed 58-case Boot/JDK converter oracle, source-specific null and
nonpositive normalization, exact sync-TTL clamping and positive ordered retry
bounds. Keep the Java resolver's deliberate millisecond-floor comparison for
function attempt budgets while retaining sub-millisecond precision elsewhere.
Check every deadline operation for overflow; do not introduce a guessed time
limit or silently truncate values. Verify actual expiry and retry behavior with
controlled Instants and real local integration, not flaky sub-millisecond sleeps.

Four independent process tests specify precision, aliases/precedence,
normalization and the resolver comparison. The first targeted RED is recorded
before implementation. No SDK changes, new runtime dependencies, configuration
framework, function-default/rate/pool implementation or footprint claim belongs
to this delivery.

Delivered pending independent acceptance: the five canonical keys map to
native `Duration` fields (`ttl`, `sync_outcome_ttl`, `max_lifetime`,
`retry_initial_backoff`, `retry_max_backoff`) and the dump exposes exact
`{secs,nanos}`. The Boot/JDK converter grammar is covered by the committed
58-case oracle; `sync-ttl` clamps at full precision; store `ttl`/`max-lifetime`
must fit Java `IdempotencyStore.toNanos`; retry bounds stay positive and
ordered. The resolver keeps the Java millisecond-floor comparison. Retention
deadlines use checked `Instant` arithmetic and keep an unrepresentable
deadline as `None` until byte eviction instead of panicking. `measure_local.py`
reads both the historical M1 integer and the precise duration shape. Local
checks passed: 8 parser tests (58 original plus 134 review oracle cases), 21
startup-input tests, 1 resolver test, 1 Caffeine variable-expiry horizon test,
5 independent duration-process tests, 412 workspace tests (2 ignored), clippy,
fmt, the 72-key inventory and 52 contract-inventory tests. Task 5b3, Task 5c and M2 remain open; no footprint
claim is made.

### Task 5c diagnostic evidence collected during 5b3b

A bounded local slow-consumer probe on the accepted `2714d5a` debug core binary
reproduced the delivery ownership gap: twelve 8 MiB responses were held by
clients that read only HTTP headers. All live execution, input and waiter gauges
were zero, while RSS was approximately 183 MiB (idle approximately 14 MiB).
Closing those clients reduced RSS to approximately 23 MiB; health remained UP
and the owned test server exited cleanly. The process retained only twelve
compact keyless outcomes. This is diagnostic evidence, not a release footprint
measurement or a comparison with Java; development activity was not isolated.
The local script/report are `.local/m2-task5c-slow-consumer-precheck.py` and
`.json`; the frozen binary SHA-256 is
`260fd69293830a1d89dbec797a7f83721f95ee41e61f3cff7af10d8b8b9886e8`.

The existing response wrapper already borrows `TerminalAnswer`; the remaining
allocation is serialization into a separate body for every caller and retention
by the transport. A delivery-only cap must not merely move unaccounted source
answers into a waiting queue. Before selecting edge admission/backpressure,
cover both source/decoded output and serialized bytes, including text escape
expansion, shared outcomes and retry failures. No new error/admission policy is
accepted by this diagnostic alone.

A second diagnostic used the same idempotency key for all twelve slow clients:
one upstream dispatch and one retained 8 MiB result still produced approximately
127 MiB RSS, falling to approximately 31 MiB after the clients closed. This
isolates repeated serialization of an already-shared answer. The local script
and report use the `m2-task5c-slow-consumer-keyed-precheck` prefix. A bounded weak
cache of encoded bodies while deliveries are active is a candidate for a first
ownership improvement without new public refusal semantics. It must preserve
fresh-versus-archived status differences and release bytes only after the last
transport-held frame disappears. Its measured benefit would not, by itself,
close the aggregate budget work for distinct results.

### Independent acceptance of Task 5b3b — 2026-12-02

Codex accepts the precise duration delivery after independent code review,
412 workspace tests (0 failures, 2 ignored), both ignored real CLI tests,
HTTPS 3, Rust SDK 3, Python SDK 3 with callback/retry/idempotency,
OpenAPI core 3 and metadata-enabled 4, fmt/clippy, inventory, 52 inventory
unit tests and 8 measurement-orchestrator tests. All 262 SDK file hashes
remain unchanged. The original 58-case oracle plus the independent 134-case
oracle both reproduce byte for byte; the Caffeine controlled-ticker probe
pins variable versus fixed expiry. See the duration review for scope/limits.
Task 5b3 as a whole remains open.

### Task 5c1 — delivery serialization sharing (accepted)

Codex prioritizes this before the remaining configuration inputs because the
same-key slow-consumer diagnostic proves a material memory multiplier.
Share one encoded invocation envelope while its HTTP deliveries remain alive,
using a small bounded weak map in AppState, native reference-counted buffer
ownership and the existing serde serializer. Preserve fresh versus archived
status fields, IDs, JSON bytes, headers and expiry; leave execution-status GET
separate. No new public refusal/admission policy, configuration knobs or
runtime dependencies. Weak metadata must be bounded and must not keep encoded
bodies alive once the final transport-held byte frame is dropped. A Body EOF
alone is not proof that its bytes were released.

Tests cover simultaneous waiters/replay, distinct IDs, status0 versus null,
cache eviction, disconnected clients, and byte frames surviving Body drop.
Re-run the same bounded local slow-client diagnostic on a frozen debug core
binary after review, including the distinct-result case; record hashes and
RSS with its limitations. The result is a measured ownership improvement,
not full aggregate byte accounting or final release footprint. Source outputs,
retry failures and distinct-result admission remain Task 5c2.

Accepted independently on 2026-12-02: 422 workspace tests, real CLI/TLS/SDK
integration, metadata, fmt/clippy and inventory passed; 262 SDK hashes remain
unchanged. The public-router RED allocation test is GREEN. Reviewer corrections
make initial-waiter concurrency deterministic and prove ownership through EOF,
Body drop and final frame-clone drop. Focused corrected tests passed.
Frozen core-debug comparison: same-key12x8MiB held RSS126.91→38.13MiB;
distinct12x8MiB182.13→155.23MiB, with health200 and clean exits. These are
bounded diagnostics, not release footprint or aggregate accounting. The latter
case still has96MiBdatafloor. Evidence and limits are in
[delivery sharing](../../testing/delivery-sharing-progress.md). Task5c2 remains
open; next implementation resumes the remaining canonical configuration.

### Task 5b3c1 — canonical global rate limiter (accepted)

Implement `nanofaas.rate.max-per-second` / `NANOFAAS_RATE_MAXPERSECOND`,
CLI > environment > default1_000_000. It is a signed Java int; zero and
negative limits intentionally refuse invocations and must not fail startup.
Use a native atomically protected epoch-second window/count, not a token
bucket or per-function limiter. Clock rollover only when now > previous;
read limit/clock once per decision. Preserve source fresh-window count1 even
when a nonpositive limit refuses the request.

Scope is POST invoke/enqueue paths, including percent-encoded suffixes; other
API and management routes are unaffected. Apply before body parsing and
controller logic. Declared oversized bodies win with413 before rate admission;
streamed oversize detected while draining a refused request also yields413.
Rate refusal drains within the ingress bound without collecting/decoding a
JSON body, then returns empty429 with Retry-After1. No unbounded drain, new
runtime dependency or custom middleware framework. Preserve catalog
fail-closed safety and verify filter-order behavior against source.

Tests: deterministic window boundaries/rollback/contention; signed config,
precedence and invalid inputs; real HTTP rate0 scope, encoded paths,
malformed-body refusal, oversized-body precedence and bounded drain. Full
compatibility checks remain required. Function-default policy is a separate
pending clarification, so its four keys remain unsupported in this assignment.

Accepted after independent verification: the startup layer recognizes the
twenty-sixth canonical key with Java `int` conversion and CLI > environment >
default precedence, and `Config.rate_max_per_second` is exposed accurately by
`--dump-config`. A native mutex-guarded epoch-second window/count is GLOBAL,
rolls over only when `now > window`, does not reset on a retrograde clock,
stores fresh-window count 1 even for a nonpositive limit, and leaves the count
unchanged on a same-window refusal. The HTTP gate runs only for POST
`:invoke`/`:enqueue`, before catalog lookup and JSON parsing. Source-derived
path matching uses the executed pinned Spring 7.1 `PathPattern` probe: a
mixed capture-plus-literal segment matches an empty captured name
(`:invoke`/`%3Ainvoke`), literal matrix parameters are stripped from every raw
segment before percent-decoding, an encoded `%3B` remains part of the name, and
the query is preserved unchanged. A declared oversized body is 413 before
admission, a refused
body is drained within the ingress bound without collecting JSON, and a
streamed overflow while draining is 413. A fully drained refusal is an empty
429 with `Retry-After: 1`; malformed transport follows the existing 400 path.
Registration, callback, management and health routes are unaffected, and
retries/callbacks never consume the quota. Deterministic unit tests reproduce
the executed pinned Java `RateLimiter` probe byte for byte; real-process tests
cover signed startup values, zero-rate HTTP scope, ingress ordering, bounded
drain and keep-alive after a drained refusal. No new dependency, admission
policy, function-default change or footprint claim is included. See
[configuration progress](../../testing/configuration-progress.md).

Independent acceptance: 445 workspace tests, two real CLI tests, TLS and both
unchanged SDK integrations passed; fmt, clippy, inventory and metadata checks
passed. See [rate review](../../reviews/2026-12-02-rate-limiter.md).

### Task 5c2a — terminal execution-status delivery sharing (accepted)

Bounded increment: share encoded terminal GET responses while preserving live
status changes, wire fields and outcome expiry/eviction. `status_snapshot`
takes the lifecycle lock once, clones the retained `Arc<TerminalAnswer>` and
copies the timestamps; the borrowed serde view is serialized after the lock is
released. The existing bounded weak delivery cache gains an explicit
`Invocation(effectiveStatus)` versus `TerminalExecutionStatus` view key, so the
two schemas can never collide. Every GET consults/sweeps the outcome store
before the cache, live status is never cached, and a completed physically
draining record without an outcome remains a 404. No new dependency, custom
encoder, aggregate admission policy or wire change was introduced.

Tests: a held terminal frame survives Body EOF/drop and a later GET shares its
allocation; POST and GET for the same execution keep distinct envelopes and
cache keys; live status changes to the terminal view; eviction/expiry returns
404 even while an old frame is held; archived status0/init-1/null fields,
cold-start metadata and the keyless compact payload keep the previous bytes;
and a large text snapshot shares the retained output allocation. The existing
ownership tests are preserved.

Accepted state: root's independent public-router test was functionally RED on
baseline `c3bfd31` (the second terminal GET allocated a separate body while the
first transport frame survived) and is now GREEN. Workspace tests, fmt, clippy
and the metadata-enabled OpenAPI tests passed locally. This is a delivery
sharing increment, not aggregate byte accounting: distinct outputs, transient
buffers, retry-failure retention and admission remain Task 5c2 work. The
precheck observed 126.2 MiB RSS with twelve slow GET readers of one 8 MiB
result, falling to 30.1 MiB after close; it is debug diagnostic evidence, not a
release footprint claim. API/management connection isolation is a separate
follow-up: a local probe confirmed that 1,024 held API connections currently
reset health requests; releasing them restores health200.

Independent final acceptance: 451 workspace tests, real CLI/TLS/unchanged SDK
integrations, fmt/clippy/inventory/metadata checks passed. The frozen-debug
GET diagnostic fell from 126.25 to 37.79 MiB while twelve readers held one 8 MiB
result, returning 29.78 MiB after close. See
[status diagnostic](../../testing/status-delivery-diagnostic.json).

- [x] Isolate API and management connection permits with a finite dedicated
  probe ceiling; prove both directions of saturation and prompt excess refusal.
- [ ] Bound incomplete ingress buffering separately from canonical retained
  input. The local 32-socket diagnostic observed 13.27→62.20 MiB RSS while the
  canonical-input gauge remained zero despite a 1 MiB configured canonical
  budget. Release oversized buffers during drain and avoid speculative full
  Content-Length allocation at header receipt. Preserve or explicitly document
  admission/refusal ordering; this is not solved by output sharing.

### Task 5c2b — management connection isolation (accepted)

Separate native semaphores preserve the API ceiling and reserve eight finite
management slots. No queue or new dependency. Two real TCP regressions were
RED on shared admission and now pass in both saturation directions; 28 focused
tests and 453 workspace tests pass, along with fmt/clippy. A frozen real
binary still responds health 200 with 1,024 held API connections. See
[management evidence](../../testing/management-capacity-progress.md).

### Task 5b3c2 — canonical retained-input reference cap (accepted for direct dispatch)

Implemented `nanofaas.invocation-capacity.max-input-references` /
`NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES` as a positive Java `int`,
default 64, through the shared Spring numeric parser and the existing CLI >
environment > default precedence, last-CLI-wins and malformed-lower-environment
suppression. `Config`, `--dump-config`, `--help` and the canonical mapping now
carry the twenty-seventh key.

The mechanism is a per-execution native reference counter/guard integrated
with the existing canonical-input ownership. The base owner starts at one
reference; every physical attempt acquires one reader reference under the
record monitor before dispatch and holds it until its transport future is
really dropped, covering success, timeout, cancellation, dispatch failure and
shutdown. Incidental `Arc`/`Bytes` clones are not counted. A retain at or above
the cap completes the attempt warm with `INPUT_CAPACITY_EXHAUSTED` and message
`canonical input reader limit reached`, releases the concurrency lease and
does not contact the upstream or return LOCAL identity. The HTTP envelope is
the ordinary warm error (`200`, `status:"error"`, `statusCode:null`), not an
invented 429. Base release is idempotent and separate from physical drain;
duplicate/stale callbacks cannot double-release or underflow. The diagnostic
`input_references` gauge returns to zero after drain or shutdown. A retry that
tries to open a reader while a prior transport still holds input is refused at
the cap, matching the source's `AttemptCoordinator` warm failure path.

Source conformance: the pinned `RetainedInputLease` state machine is mirrored
by a Rust unit probe (base 1, retain at `>= max` throws, idempotent base close,
zero-drain). The no-queue direct scheduler does not retain a queued-input
reference at retry preparation; Java's queued lease counts against the same
cap. That difference and the source's max-1 retry-preparation exception are
recorded as scope limits, not hidden as parity. Newly consulted classes and
the `InvocationCapacityTest` transitions are pinned in the manifest.

Tests: default 64; accepted 1/2/hex 64/`i32::MAX`; rejected 0/negative/empty/
overflow and CLI precedence; max 1 refuses LOCAL and EXTERNAL before upstream/
identity; max 2 admits ordinary LOCAL and EXTERNAL; two executions each hold
base+physical without consuming another's cap; a retryable callback with the
prior transport still gated cannot exceed the cap and returns
`INPUT_CAPACITY_EXHAUSTED`; duplicate/stale callbacks do not release a guard;
all gauges return to zero after physical drain and shutdown. This limits
physical readers, not aggregate payload, ingress or output memory. Existing
SDKs stay unchanged.


Independent acceptance of Task 5b3c2: 464 workspace tests, two real CLI tests,
three TLS probes, three Rust SDK probes, three Python SDK probes with
callbacks/retry/idempotency, four metadata checks, 52 inventory tests, fmt and
clippy passed. All 262 SDK hashes unchanged. Physical-reader ownership and
callback-overlapping retry were checked independently; queued reference
semantics remain explicitly pending M3. See configuration-progress.md.


### Task 5c2c — ingress buffer allocation (independently accepted)

Measured problem: 32 incomplete one-MiB request bodies retain about 49 MiB
above baseline before canonical-input admission. This is separate from the
canonical-input quota and is not evidence of a leak. `read_limited_body`
grows a native Vec geometrically; `clear()` also retains its allocation while
an oversized request is drained.

Codex decision within the approved memory work: preserve HTTP status, body
limits, refusal ordering, keep-alive/drain behavior and configuration. Allocate
only after bytes arrive, cap requested geometric growth at the body limit,
and drop the collected allocation as soon as the body is oversized. Use native
Vec operations, without dependencies, custom allocators or a new admission
policy. Never reserve the full Content-Length merely from headers. This limits
requested allocation size, not the allocator's RSS or total concurrent memory.

DeepSeek implements and supplies focused regressions; Codex reviews and repeats
the bounded local diagnostic before/after. Verify valid bodies spanning frames,
exact-limit and over-limit bodies, connection reuse below the drain ceiling,
and close above it. Run workspace tests, fmt and clippy after the focused checks.
Aggregate ingress/delivery budgets and explicit edge profiles remain open.

Delivery: `read_limited_body` now allocates lazily, grows the collected Vec
geometrically but caps the requested capacity at the configured body limit via
`reserve_exact`, and replaces the partial buffer with a fresh `Vec` as soon as
the body is oversized, before awaiting the next drain frame. Declared
Content-Length precheck, malformed precedence, drain ceiling, admission and
response semantics are unchanged; no Content-Length preallocation, dependency,
configuration flag or custom buffer type was added. Six focused unit tests
cover multiframe content and exact-limit preservation, zero allocation before
data, non-power-of-two limits (RED at 1_200 requested bytes on baseline),
oversize drain through EOF, drain-ceiling stop and malformed precedence.
Existing ingress boundary/reuse and rate tests pass; the workspace has 470
passing tests (two ignored real-CLI tests), with fmt and clippy clean. The drop
timing is a structural guarantee; runtime allocation observation would require
test-only allocator instrumentation and was not added. Root still owns the
32-socket real-process before/after diagnostic. This bounds requested
allocation size, not allocator RSS or aggregate concurrent ingress memory. See
[ingress buffer progress](../../testing/ingress-buffer-progress.md).


Task 5c2c independent acceptance: 470 workspace tests, real CLI/TLS/unchanged
SDK integrations, metadata, fmt/clippy and contract inventory passed; 262 SDK
hashes unchanged. The bounded before/after diagnostics did not demonstrate an
RSS reduction (1MiB bodies:62.12→62.38MiB;600000-byte bodies:47.12→46.77MiB).
Accept the requested-capacity correction, not an aggregate memory/footprint
claim. See docs/testing/ingress-buffer-progress.md and its diagnostic JSON.


### Task 5b4 — invocation method validation (independently accepted)

Close the source-derived gap left by Task 5b3c1: reject blank invocation names
and execution-status IDs using Hibernate Validator's Java `String.isBlank`
semantics. Rate refusal remains before method validation. For nonempty bodies,
typed timeout-header conversion and method constraints precede the controller's
manual JSON parsing. Empty required bodies and transport/codec failures remain
framework errors before method invocation. Do not invent ordering for the Java
set of combined constraint violations. Reuse existing validation helpers.

Root has reproduced current wrong 404s against the frozen server and executed
the actual pinned Hibernate validator on 15 null/empty/Unicode cases. DeepSeek
implements focused regressions and minimal corrections; SDKs/Java stay intact.
Codex independently reviews process responses and integration checks. Keep this
separate from function-default validation, approved as D13 and delivered in Task 5b3d below.

Delivery: invoke/enqueue names and GET execution IDs now apply the pinned
`@NotBlank` constraint with Hibernate Validator 9.1.6.Final `String.isBlank`
semantics, reusing `java_is_whitespace`. Blank names return the Java
`VALIDATION_ERROR` body with `name: Function name is required`; blank GET IDs
return `executionId: Execution ID is required`. Empty captures and
encoded-colon invocations reach validation; an empty GET path segment remains
an unmatched 404. Rate/ingress/media precedence is preserved. For nonempty
bodies, typed `X-Timeout-Ms` conversion wins over constraints and manual JSON
parsing; conversion failure returns `BAD_REQUEST` `Type mismatch.`. Method
constraints precede the controller's JSON/input checks; combined name+range
details are tested as an unordered set. Enqueue ignores the timeout header.
Empty required bodies keep the existing framework `BAD_REQUEST` path.
The actual pinned validator oracle and hashes are tracked in
`tools/java-oracles/notblank-*`. Focused regressions (6) cover Unicode,
empty captures, GET status, refusal priority, malformed JSON with invalid
conversion/range, missing input with a blank name, combined constraints and the
ignored enqueue timeout. Existing HTTP suites pass; workspace **478 passed,
0 failed, 2 ignored** (two ordinary CLI tests, including the root independent
review suite); fmt and clippy clean. The empty-body-versus-header-conversion
tie preserves the existing Rust body-first behavior. Parameter order in a
reactive zip does not alone prove asynchronous error precedence; no full Java
controller/server oracle was run for that combined tie. No new dependency, config flag, status code, framework or routing change.
See [HTTP compatibility progress](../../testing/http-compatibility-progress.md)
and [invocation method validation review](../../reviews/2026-12-02-invocation-method-validation.md).


Task 5b4 accepted after Codex independently ran 478 workspace tests, 48 focused
HTTP/lifecycle checks, real CLI/TLS/unchanged SDK integrations and metadata
checks; fmt/clippy/inventory passed and 262 SDK hashes are unchanged. The
simultaneous empty-body/header-error tie remains explicitly unproven, not a
claimed Java-equivalence result.


### Task 5c2d — explicit inbound API connection limit (accepted)

Expose existing `Config.max_connections` as Rust-only `--max-api-connections N`
(or `=N`), with default 1024 unchanged and last valid CLI occurrence winning.
The canonical outbound `nanofaas.http-client.max-connections` remains distinct
and unsupported. Reuse native admission: close excess accepted sockets without
queueing, keep eight separate management permits, release permits on connection
drop. Reject zero, malformed/overflowing integers and values exceeding Tokio's
native semaphore range before opening ports; validate the range for programmatic
Config too. No new environment alias, dependency or aggregate memory policy.

Two process tests were RED for the unsupported flag. Implementation adds the
parser arm/help text and native range validation. Tests cover dump/defaults,
invalid values, precedence, no outbound-property alias, held 100-continue API
connection, excess close, management health and reuse after the held socket
closes. The initial test expected exit 2 incorrectly: the existing server uses
exit 1 for configuration errors, and that fixture was corrected without changing
production exit behavior. Broader lifecycle/startup checks precede acceptance.


Accepted after 24 focused tests and a final workspace run of 480 passed,
zero failed, two ordinary CLI ignores. Fmt/clippy/inventory pass, help shows
the flag and all 262 SDK hashes remain unchanged. The first workspace run
encountered a readiness timeout in an existing LOCAL catalog-restart test;
the exact test and then the whole workspace passed without code changes.
The cause was not established and is not claimed fixed. Full SDK/TLS/CLI
integrations from 5b4 were not repeated for this additive startup flag.


### Task 5c2e — upstream buffer growth (accepted)

The response collector now shares the existing bounded-growth helper with
ingress. Actual RED at capacity 1,200 for 600 + 400 bytes with a 1,000-byte cap, then GREEN after
reuse of the helper; no new public refusal semantics. Two collector tests,
six ingress tests, 531 workspace tests, clippy/fmt/inventory and real local
production HTTPS/Rust SDK/Python SDK probes passed. See [evidence and limits](../../testing/response-buffer-progress.md).
No aggregate memory or RSS improvement claim; those tasks remain open.

### Task 5b3d — configured function defaults (accepted)

D13 startup bounds implemented for all four canonical keys. Explicit function
fields win; the timeout/retry budget is checked after per-function resolution,
not at startup. Resolved persistent specs retain their values across restart.
Independent checks: 12 process tests (including all defaults at i32::MAX),
545 workspace tests, clippy/fmt/inventory, CLI/TLS/Rust SDK/Python SDK and
build-metadata/OpenAPI. The 28-case actual Java Binder oracle reproduces byte
for byte; 262 SDK file hashes unchanged. See [evidence](../../testing/function-defaults-progress.md).
Task 5b3 and M2 remain open for remaining configuration and memory work.


Outbound pool transport Slice 3a is independently accepted on 2026-12-02:
567 workspace tests plus local SDK/TLS/CLI checks. See the
[pool plan](2026-12-02-outbound-http-pool.md) and
[production evidence](../../testing/http-pool-transport-progress.md).
Registry/catalog references and aggregate gauges are now accepted as Slice 3b
after 580 independent workspace tests, catalog process checks and unchanged SDK
hashes; see [lifecycle evidence](../../testing/http-pool-lifecycle-progress.md).
All eight canonical pool keys are now accepted in Slice 4, with 597 independent
workspace tests and 82 process comparisons to the Java Binder oracle;
[evidence](../../testing/http-pool-configuration-progress.md). This does not
close M2, aggregate memory budgets or the full configuration inventory.

Retry-error retention now has a [bounded local release diagnostic](../../testing/retry-retention-diagnostic.md):
1/4/12 failures of 8 MiB each stay queued under a 60 s Retry-After hint, including
a two-second held observation, then successful callbacks release live ownership.
The 12-message case retains 96 MiB of text and observes 117.61 MiB RSS while queued;
13.77 MiB after callbacks. This is source 53ab66a, not complete-M2 acceptance.
Actual retry-start/replacement and aggregate policy remain open.

### Task 5c2f — share the retained retry answer (next)

`conclude_attempt` receives an Arc but currently clones its inner TerminalAnswer
into the pending retry, copying large error/header strings. Store the existing
Arc instead. First reproduce the eager copy with a backing-pointer regression;
then preserve refusal/retirement error fields and copy-on-write cold metadata.
Existing retries, callback fencing and release transitions must keep passing.
No new limits, error codes, profile or aggregate-memory claim. Verify focused
retry tests, workspace/clippy/fmt and unchanged SDK probes before acceptance.
