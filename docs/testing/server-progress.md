# Rust control-plane progress

For current registrations, see the [Java #387 contract update](contract-decisions.md#registrazione-senza-provider-dopo-java-387).
Missing providers now return 503. The M1 status below records the earlier behavior.

Date: 2026-12-02. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Status: **M1 accepted; M2 Tasks 2–4, LOCAL Task 5a, HTTP Task 5b1 and text charset Task 5b2 independently accepted. Task 5b3a is independently accepted; Task 5b3 and 5c remain open.**
M1 delivered the bounded EXTERNAL registry, HTTP dispatch, lifecycle and CLI.
[Composition](composition-progress.md) and the [absolute footprint baseline](footprint-m1-baseline.md)
are accepted; the strict nominal-rate limitation remains documented. M2 Task 2a
adds callback completion, with logical execution quota released at settlement
and physical input/concurrency retained until transport drain. M2 Task 2b adds
bounded retry scheduling (Java default four attempts, capped jittered backoff,
Retry-After hints and a 264-job bound); see [retry progress](retry-progress.md).
M2 Task 3b adds the bounded idempotency-key store and its HTTP integration
(shared keyed waiters, 409 pending, 410 tombstone, 429 key budget); see
[idempotency progress](idempotency-progress.md). M2 Task 4b is independently accepted: the durable catalog is restored before
listeners bind, mutations are owned transactions, PATCH follows the Java
`FunctionUpdateRequest` contract, and unavailable managed recovery records are
hidden and refused with 409. See [catalog progress](catalog-progress.md).
LOCAL identity dispatch is independently accepted in Task 5a; see [LOCAL evidence](local-progress.md). Header byte preservation, Spring binding and cold-start metadata are independently accepted in [Task 5b1](http-compatibility-progress.md). Text charset decoding, configuration and aggregate memory ownership remain Tasks 5b2/5b3/5c. Provider application/reconciliation remains M4.

## Workspace

- `platform/libs/protocol` — JSON wire types only (`FunctionSpec`, `FunctionResponse`,
  nested resource/scaling/offload types, enums, error bodies).
- `crates/control-plane` — library plus the `nanofaas-control-plane` binary.
  It now contains the invocation admission/dispatch/retention module
  (`src/invocation.rs`); separate CLI and composition tooling crates, with no
  provider dependency in the default core.
- `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml` pinned to Rust 1.100.1
  (minimal profile with rustfmt/clippy).
- `default = []` in both crates. Tokio current-thread runtime, Axum 0.8,
  Serde 1 and serde_json 1; no provider or heavyweight backend dependency.

## Configuration and startup

`Config` defaults:

| Setting | Default | Nature |
|---|---|---|
| API listen | `127.0.0.1:8080` | Local experimental safety |
| Management listen | `127.0.0.1:8081` | Local experimental safety |
| `max_functions` | `1024` | **Provisional internal limit**, not Java parity |
| `max_registry_bytes` | `8 MiB` | **Provisional internal limit**, not Java parity |
| `max_registration_body_bytes` | `1 MiB` | **Provisional internal limit**, not Java parity |
| `catalog_path` | `build/nanofaas/functions.json` | Java `nanofaas.registry.path`, relative to the process working directory |
| `catalog_max_bytes` | `8 MiB` | **Provisional** bound on the serialized catalog document, separate from the registry byte gauge |
| `experimental_in_memory` | `false` | Explicit volatile test mode; never touches disk |

These limits are experimental bounds. They are not asserted as Java values and
can be revisited after measurement.

Startup:

- Persistent mode is the default. The catalog loads before either listener
  binds; malformed, unknown-schema, over-count or over-byte catalogs exit
  non-zero with no port served.
- `--catalog-path PATH` selects the catalog file. `NANOFAAS_REGISTRY_PATH`
  supplies the same default when the flag is absent; the flag wins over the
  environment. The Java default is `build/nanofaas/functions.json`.
- `--catalog-max-bytes N` sets the positive serialized-document bound
  (provisional default 8 MiB).
- `--experimental-in-memory` opts into the volatile test mode. It never loads
  or writes the catalog and rejects an explicit `--catalog-path` or
  `NANOFAAS_REGISTRY_PATH`. With it, startup writes a stderr warning that the
  registry is volatile and lost on restart.
- `--listen ADDR` and `--management-listen ADDR` accept socket addresses
  (defaults above); `--listen=ADDR` forms are accepted too. The canonical
  `--server.port` and `--management.server.port` forms change only the port of
  the existing loopback default; a full `--listen` overrides the environment
  port. Port `0` is valid; invalid or out-of-range ports fail before bind.
- `--dump-config` prints the validated effective configuration, including the
  effective catalog path and bound, without binding ports or reading the
  catalog.
- `--help` prints usage and exits zero, listing the canonical inputs this build
  actually supports and the categories that remain unsupported.
- Unknown flags and positional arguments are rejected before binding.
- Task 5b3a (independently accepted) maps twenty canonical Java
  properties/environment spellings for mechanisms that already exist: the two
  ports, the registry path, `basic`/`soak` metrics, execution-store
  max-keys/max-outcomes/max-outcome-bytes, the eleven invocation-capacity
  limits excluding `max-input-references`, and the HTTP response-body/idle
  limits. Command line (last occurrence, aliases included) wins over the
  environment, which wins over defaults; a malformed environment value is not
  parsed when the command line sets the same property. The canonical ingress
  limit also gates registration, PATCH and callback JSON readers; invocation
  and enqueue keep their distinct empty `413`. See
  [configuration progress](configuration-progress.md).
- Other `NANOFAAS_*` runtime inputs, the remaining duration/retry/ttl keys,
  function defaults, rate limiting, outbound pool policy, provider/queue/module
  settings and explicitly configured Spring/JVM inputs remain rejected with an
  explicit property/next-area diagnostic. `NANOFAAS_JAVA_ROOT` remains the
  development-only reference path.
- Both listeners are bound before either serves. If either bind fails, no
  server starts.
- SIGTERM/SIGINT trigger graceful shutdown of both servers and a zero exit.
  Accepted catalog mutations are joined before exit; the drain deadline bounds
  the wait.

No Spring runtime configuration is emulated; explicitly configured Spring/JVM
inputs are diagnosed instead of silently ignored.

## HTTP surface implemented

API listener:

- `POST /v1/functions` — register an EXTERNAL function; an acknowledged
  registration is durably published before the visible commit.
- `GET /v1/functions` — list available functions; unavailable managed recovery
  records are retained but hidden.
- `GET /v1/functions/{name}` — get one available function (404 when hidden).
- `PATCH /v1/functions/{name}` — Java `FunctionUpdateRequest`: only
  `concurrency`, `timeoutMs`, `maxRetries` and `concurrencyControl`; unknown or
  immutable fields are rejected, nulls preserve, the control block is replaced
  wholesale, and an equal record does not save. The incarnation is preserved.
- `DELETE /v1/functions/{name}` — delete and durably commit an available
  function. A managed recovery record whose provider is unavailable is not
  forgotten: DELETE answers 503 and keeps it.
- `POST /v1/functions/{name}:invoke` — admit, dispatch and wait for one EXTERNAL
  invocation; returns the Java-shaped invocation envelope.
- `POST /v1/functions/{name}:enqueue` — binds the body, then `501` because no
  async-queue module is loaded.
- `GET /v1/executions/{execution_id}` — retained execution status.
- `POST /v1/internal/executions/{execution_id}:complete` — M2 Task 2a binds
  `InvocationResult` (malformed body `400`, wrong media type `415`) and always
  returns `204` for a valid request, including an unknown, stale or duplicate
  execution id. A positive `X-Dispatch-Attempt` fences the current attempt; one
  physical attempt is number 1. Absent, blank, unparsable, overflowing or
  non-positive values use Java's unspecified legacy completion path. The
  callback selects one logical outcome, wakes the waiting caller and archives
  the compact keyless status; the physical transport keeps its input and
  concurrency ownership until it drains. Bounded retry scheduling and keyed
  idempotency are implemented; see the retry and idempotency progress notes.

Management listener only:

- `GET /actuator/health`
- `GET /actuator/health/liveness`
- `GET /actuator/health/readiness`

Liveness and normal readiness answer `200` with `{"status":"UP"}`. After a
post-rename catalog `CommitUncertain` failure the process fails closed:
readiness answers `503` with `{"status":"DOWN"}` and mutations, function reads
and invocations are refused until restart; liveness remains UP. The API listener does not expose
these routes, and `/healthz` is not served. `/actuator/prometheus` is
management-only; see
[configuration and ownership metrics](observability-progress.md).
`/openapi.yaml` serves the composed core contract on the API listener; its
retry, idempotency, catalog and metadata subsets are verified.

Registration semantics:

- JSON unknown fields are rejected as `400 BAD_REQUEST`.
- Invalid enum values, wrong field types, malformed JSON and empty bodies are
  rejected as `400 BAD_REQUEST`.
- Bean Validation defaults mirrored from `FunctionSpec`: `name`/`image`
  `@NotBlank`, `timeoutMs`/`concurrency`/`queueSize` `@Min(1)`,
  `maxRetries` `@Min(0)`, nested resource positivity/digits and
  request-within-limit, scaling replica bounds. Errors use the Java-shaped
  `VALIDATION_ERROR` body with ordered details.
- `FunctionSpecResolver` defaults: `command=[]`, `env={}`, `timeoutMs=30000`,
  `concurrency=4`, `queueSize=100`, `maxRetries=3`, omitted
  `executionMode=DEPLOYMENT`. EXTERNAL keeps a nullable `scalingConfig` exactly
  as supplied (omitted stays omitted).
- Valid requests requiring unimplemented capabilities are refused before
  registry mutation with `501` and
  `{"error":"PORTING_CAPABILITY_UNAVAILABLE","message":"Capability unavailable in experimental M1","capability":"..."}`:
  non-EXTERNAL (including omitted mode) → `execution-mode`. Effective
  `maxRetries` (including the Java default 3) is implemented for EXTERNAL
  functions in M2 Task 2b. Malformed input is validated first.
- Duplicate registration → `409 FUNCTION_ALREADY_EXISTS`, checked and inserted
  atomically under the registry lock. A name reserved by an unavailable managed
  recovery record → `409 FUNCTION_APPLICATION_PENDING` instead.
- Registry count or byte capacity exhaustion → `503 SERVICE_UNAVAILABLE`.
  Unavailable recovery records count toward both budgets.
- Missing get/delete → `404` with JSON `FUNCTION_NOT_FOUND`; delete success →
  `204` with an empty body. Deleting a managed recovery record whose provider is
  unavailable → `503` and the record is retained.
- Registration body is bounded by Axum's body limit; oversize → `413`.
- Acknowledged register/PATCH/DELETE mutations are durably published before the
  visible commit. A pre-rename failure answers `503` with the old disk and
  visible state intact. A post-rename parent-sync failure fails closed
  (readiness DOWN, mutations/invocations `503`).

PATCH semantics: only `concurrency >= 1`, `timeoutMs >= 1`, `maxRetries >= 0`
and `concurrencyControl` are accepted. Unknown/immutable fields are rejected
with `400`; nulls preserve; the control block replaces the whole block while
retaining the other scaling fields. An equal record without a pending
application neither saves nor notifies. PATCH preserves the registration
incarnation; DELETE followed by re-register creates a new generation. An
unavailable managed recovery record answers `409 FUNCTION_APPLICATION_PENDING`.

Responses use `requestedExecutionMode` / `effectiveExecutionMode`, never
`executionMode`, and omit null optional fields like Java `FunctionResponse`
(`@JsonInclude(NON_NULL)`). Resolved `command` and `env` are always present.

## Invocation admission and input validation

`:invoke` and `:enqueue` require an `application/json` (or `application/*+json`)
body, reject unknown fields, and require a non-null `input`. Metadata/headers
maps must bind to `Map<String,String>`. Oversized ingress bodies return `413`;
the bounded drain keeps an HTTP/1.1 connection reusable up to the drain ceiling.

Retained-input validation mirrors Java `RawJsonReader`/`RetainedInputEstimator`
and checks depth, container width, nodes and bytes in that order. Counts are
token-based: a container contributes two nodes (start/end) plus one per object
key, depth is the deepest inside-container level, and width is `members + 1`
for arrays and `2 x members + 1` for objects. The scan consumes raw lexemes
through Serde's parser rather than building a DOM: duplicate object keys remain
visible, numbers such as `2.50` and large integers count as one scalar, and a
user object that literally contains `"$serde_json::private::Number"` is still
counted as an object. The forwarded upstream body embeds the caller's `input`
as its original `RawValue` bytes.

## EXTERNAL dispatch

An EXTERNAL endpoint is called once with the bounded upstream body; the caller's
wait timeout does not cancel the detached dispatch. A marked
(`X-NanoFaaS-Function-Status: true`) response treats a blank body as no output
and parses non-blank bodies as raw JSON. An unmarked `2xx` response decodes by
declared media type: JSON is parsed (malformed JSON, including whitespace-only,
is `502 EXTERNAL_ERROR`), `text/plain` stays a string (including whitespace),
and anything else is base64 with `encoding=base64`. An empty unmarked body is
`null`. Non-2xx upstream responses map to `EXTERNAL_ERROR` (or the recognised
429/503 runtime codes) with a bounded message.

## Registry accounting

The registry is bounded by count and bytes. Byte accounting is
`serialized FunctionResponse length + 64 bytes` per entry
(`registry::retained_bytes`). This is a deliberate internal accounting estimate,
not an allocator measurement. Unavailable recovery records are included in both
budgets even though they are hidden from public reads. Deleting an entry
subtracts its exact recorded bytes, so capacity is released. Tests verify
count/byte rejection and release,
including a concurrent duplicate-registration race.

## Execution lifecycle and retention (Task 2c)

- Caller wait and detached dispatch are independent. A waiter timeout returns
  `408` with the compact timeout envelope while the execution keeps its
  execution/input/concurrency ownership; a caller disconnect releases only the
  waiter reservation. Capacity is released once by the `ExecutionOwnership` RAII
  guard when dispatch ends.
- M2 Task 2a splits the admission reservation lifetimes, following
  `InvocationQuotaLifecycleIntegrationTest` and `ExecutionInputResources`: the
  logical execution reservation is released at settlement (HTTP completion,
  callback selection or administrative expiry), while the canonical input bytes
  and the concurrency slot stay charged until the physical transport drains. A
  shared exactly-once flag makes the settlement and the ownership drop agree,
  including a callback that wins before dispatch starts.
- Admission reserves execution/input before waiter and rolls back on refusal.
  Execution/input/waiter quotas return the Java-shaped `429`
  `INVOCATION_QUOTA_EXCEEDED` body with `Retry-After: 1`; direct per-function
  concurrency saturation is the Java empty `429`. Caps are exercised under two
  functions.
- Registration checks `timeoutMs x (maxRetries + 1)` against the running
  `Config.max_lifetime_ms`, not a hard-coded 30 minutes.
- Header filtering replaces, never merges, the body `headers` map. Every
  `Connection` occurrence nominates hop-by-hop names; caller-supplied
  execution/dispatch/trace/timeout/idempotency headers are stripped. The raw
  input lexemes (whitespace, `2.50`) are forwarded unchanged.
- Ingress is bounded before parsing (declared `Content-Length` and chunked
  bytes), drains a bounded oversize body so the HTTP/1.1 connection stays
  reusable, and leaves no residual state across repeated oversize refusals.
- Upstream response bytes are capped for declared `Content-Length`, chunked and
  close-delimited bodies. Transport refusal, upstream HTTP errors and dispatch
  deadline (`504 EXTERNAL_TIMEOUT`) all release owners.
- Delete/re-register creates a new generation. Concurrency is counted per
  generation; per-name execution ownership spans both generations until each
  dispatch drains.
- Shutdown aborts owned executions and closes listeners/connections within
  `shutdown_drain_ms`. The retention sweep holds only a weak reference to the
  invocation state.
- Outcome retention uses one insertion path for terminal publication and
  administrative max-lifetime expiration. Both enforce `outcome_bytes` by
  evicting oldest entries; expired outcomes and the order index are compacted.
- The outcome weight is a conservative Rust allocation estimate, not a Java
  116-byte parity value and not an RSS cap. It includes
  `size_of::<RetainedOutcome>()`, map and order-index slots, the execution id
  twice (key plus index), optional error-string capacities, and the retained
  terminal-execution header map plus its actual strings, each with slack.
  Compact keyless SYNC outcomes drop output and encoding but preserve the
  selected `statusCode` and only the exact `X-NanoFaaS-Terminal-Execution-Id`
  header, matching `ExecutionRecord.toOutcome`; Java's `NO_STATUS` sentinel
  (null or 0) maps back to null in the archived GET, while the waiting caller
  keeps the original callback value. The JSON header key is lowercase per D10. Generic keyed payload accounting remains deferred until idempotency
  retention is implemented.
- Maximum execution lifetime uses a monotonic admission instant, independently
  of public wall-clock timestamps. The first terminal transition wins; a late
  publisher cannot replace it or append another retention-index entry. Dispatch
  starts only after its cancellation handle is attached, and successful completion
  releases execution/input/concurrency ownership before waking the caller.
- Invocation snapshots are observation-only and do not run retention
  maintenance; `GET /v1/executions/{id}` and the background sweep do. A metrics
  scrape therefore exposes expired-but-retained state instead of repairing it.

## Tests run locally

Integration tests (real TCP listeners on `127.0.0.1:0`, real child
processes):

- `crates/control-plane/tests/external_contract.rs` loads the fixture corpus
  and runs all **40 M1 cases** (management plus invocation/enqueue/dispatch).
  It uses `expectedForM1` where a deviation exists, otherwise the Java
  `expected`; it asserts status, required/forbidden headers, JSON subsets,
  absent pointers, dynamic fields, and FunctionResponse null omissions. The
  D10 permanent delta lowercases only envelope `headers` map keys; the runner
  also verifies actual keys are lowercase while other JSON stays strict.
  Fixture functions are created through HTTP registration.
- `crates/control-plane/tests/input_shape_review.rs` pins the Java
  `RawJsonReader` token counts at the exact limits and one below, including
  duplicate keys, decimal/large-integer scalars and the synthetic-number-key
  collision.
- `crates/control-plane/tests/response_whitespace_review.rs` pins marked vs
  unmarked decoding: plain-text and binary whitespace are preserved, unmarked
  JSON whitespace is `502 EXTERNAL_ERROR`.
- `crates/control-plane/tests/callback_review.rs` pins callback body binding
  (malformed/null/empty `400`, wrong media type `415`, valid unknown execution
  `204`).
- `crates/control-plane/tests/retry_callback.rs` covers Task 2a: callback
  completion of a held caller with physical capacity still reserved, HTTP-first
  completion, stale/duplicate/unspecified attempts, `Integer.parseInt` parsing
  (`+1`, leading zeros, maximum signed value, overflow, no parser trim, wire
  OWS), late callback after `408`, caller disconnect, shutdown after logical
  completion, delete/re-register isolation, malformed bodies, failure without
  error details, raw number precision, and callback-selected status/header/
  encoding semantics.
- `crates/control-plane/tests/callback_ownership_review.rs` is Codex-owned and
  independently pins physical drain after callback, shutdown ownership,
  out-of-range status preservation, and nullable `ErrorInfo` fields.
- `crates/control-plane/tests/retry_scheduling.rs` covers Task 2b: four attempts
  at the Java default, recovery on attempt 2, raw input/trace/execution-id
  preservation with increasing `X-Dispatch-Attempt`, marked 429/500 no-retry,
  retry-eligible callback failure not notified, stale and queued callback
  fencing, terminal callback cancellation, capacity refusal preserving the
  failed answer, waiting ownership without capacity, late HTTP after callback
  preparation, lifetime equality and shutdown cancellation.
- `crates/control-plane/tests/retry_ownership_review.rs` and
  `tests/retry_timing_review.rs` are Codex-owned independent regressions for the
  held-lease refusal, two concurrent transports with stale fencing, queued
  callback, overflowing/conflicting `Retry-After`, the 264-job bound, generation
  retirement and the corrected half-duration arithmetic.
- `crates/control-plane/tests/shutdown_review.rs` pins that shutdown closes an
  incomplete request connection before returning.
- `crates/control-plane/tests/registry_management.rs` covers defaults/omissions,
  EXTERNAL scaling pass-through, resource echo with the source numeric shape,
  malformed input, capability refusals, concurrent duplicate registration,
  count capacity, byte capacity/release, registration body limit, and
  management-only health.
- `crates/control-plane/tests/process_lifecycle.rs` covers persistent startup
  without the volatile flag, a missing `--catalog-path` value, volatile mode
  rejecting an explicit catalog path, `--help`, custom ports, health, SIGTERM
  exit, unsupported environment rejection, and volatile-catalog restart.
- `crates/control-plane/tests/catalog_restart.rs` (11 child-process tests) covers
  register/restart/invoke, delete/restart absence, simultaneous distinct
  registrations, PATCH restart and no-op byte equality, malformed/unknown/over-
  limit startup failure before listeners, unavailable managed recovery-record
  preservation and 409 dispatch, a real pre-rename permission failure,
  SIGKILL after acknowledgement, `NANOFAAS_REGISTRY_PATH`
  mapping, and volatile/explicit-path rejection.
- `crates/control-plane/tests/catalog_generation.rs` pins that a delete during a
  held invocation cannot let the old physical work debit the recreated
  generation. Codex's `catalog_patch_review.rs` pins the PATCH contract and
  capacity-PATCH incarnation isolation; the lib module also includes Codex's
  coordinator/delete-retirement reviews.
- `crates/control-plane/tests/lifecycle_capacity.rs` (20 tests, real TCP
  listeners and fake upstream gates) covers S1 (waiter timeout and caller
  disconnect ownership), S3 header forging/nominations/raw lexemes, S4 ingress
  64-byte boundary/chunked reuse/repeated oversize enqueue, S5 transport
  failures and `504` deadline ownership release, S6 immediate compact terminal
  status, S7 unsupported-request non-admission/non-dispatch, execution/input/
  waiter quotas under two functions, direct concurrency saturation, outcome TTL
  and byte eviction, repeated load/drain cycles, generation isolation across
  delete/re-register, shutdown cancellation, upstream response caps for
  declared/chunked/close-delimited bodies, connection-cap refusal, near
  input-shape limit cleanup, and the config-bounded registration budget.
- `crates/control-plane/src/invocation.rs` unit tests additionally pin the
  attach/publication race (a completed execution is not aborted; a task
  attached after shutdown is), the administrative-expiration retention
  insertion path, and the conservative outcome weight (record size, duplicate
  id, map/order slots, error strings). The administrative expiration path is
  library-tested because registration now refuses attempt budgets that would
  reach `max_lifetime_ms`, so the HTTP path cannot reach it deterministically in
  M1.

Commands:

```
cargo test --workspace --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
```

Historical M1 Task 2c result (before composition and M2): `cargo test --workspace --locked` passed
**86 control-plane test functions** (14 library/unit tests, 1 fixture runner
executing 40 M1 cases, 4 Codex-owned callback-ownership review tests, 13
Task 2a callback/attempt tests, 1 callback-binding test, 1 shutdown test, 20
lifecycle/capacity tests, 5 observability tests, 3 OpenAPI tests, 12 registry
tests, 7 process tests, 1 input-shape test, 3 response-whitespace tests, 1
build-metadata test) and **54 CLI contract tests** plus 2 ignored real-server
CLI integrations.
The two explicit real-server CLI integrations are ignored by default and pass
when run with `cargo test -p nanofaas-cli --locked --test cli_contract --
--ignored`. Format and Clippy are clean. The contract inventory checker also
verifies all 40 cases and their source hashes. DeepSeek Task 2c evidence is in `.local/task2c-tests.txt`; independent final
review evidence is in `.local/task2c-final-review-red.txt` and
`.local/task2c-reviewed-tests.txt` (not committed). Three additional private-store
regressions cover wall-clock discontinuities and late terminal publication.

Codex independently added the six review regressions and reproduced their
failures before correction. The final review also removed owned copies of
nested raw JSON during shape counting. Connection tasks are explicitly tracked,
completed tasks are reaped during normal serving, and shutdown cancels and joins
the owned connections instead of only dropping Axum's outer serve future.

Review corrected decimal CPU precision loss, silent unsupported runtime environment
inputs, and missing validation that attempt timeout budgets stay below the
configured execution max lifetime (30 minutes by default).
Serde preserves number precision before digit validation. The supported Rust floor
is the tested 1.100.1, not an unverified 1.85. Process tests also clean up their
child on assertion failure.

## Known gaps (explicit)

- `:invoke` dispatch, execution status, `:enqueue` refusal, callback completion,
  bounded retry scheduling and idempotency-key ownership are implemented.
  Task 3b is implemented and awaits independent acceptance; see
  [idempotency evidence](idempotency-progress.md). Task 2c integrated
  expiry/deletion/shutdown/saturation and SDK/CLI checks are accepted; see
  [retry evidence](retry-progress.md).
- The keyed lifecycle is exercised by the new HTTP tests and the independent
  Codex regressions. The full M2 core still needs catalog persistence and LOCAL.
- Canonical startup maps `ingress-body-bytes` to the global JSON body limit,
  including callback binding. Programmatic `Config` can still override the
  separate `max_registration_body_bytes` field; see Task 5b3a configuration
  evidence above.
- `PATCH /v1/functions/{name}` and replica routes are M2/M4; they are absent,
  not stubbed as success.
- Catalog persistence, restart recovery and pending removal are not
  implemented; M1 is volatile and refuses persistent configuration.
- `/openapi.yaml` and optional build-metadata composition are verified in
  [composition progress](composition-progress.md). Prometheus and effective config dump are verified
  in [observability progress](observability-progress.md).
- Real outbound HTTPS certificate checks and unchanged Rust SDK dispatch are
  verified separately: [HTTPS](https-progress.md), [SDK](sdk-compatibility-progress.md).
- Administrative max-lifetime expiration is exercised at library level because
  registration refuses attempt budgets that would reach `max_lifetime_ms`; the
  HTTP path cannot reach that sweep deterministically in M1.
- The M1 CLI subset is verified, including real-server invocation integration;
  see [CLI progress](cli-progress.md). Full CLI functionality remains M5.
- No Java runtime comparison was executed locally. Fixture expectations were
  read from the pinned Java sources/tests, not produced by running Java.
- Jackson coercion and nullable collection-element behaviour are not fully
  emulated; typed Serde parsing rejects values that Java Jackson might coerce.
  This is a remaining compatibility gap for M2, not verified parity.
- The registry limits (1024 functions, 8 MiB, 1 MiB body) are provisional
  experimental bounds, not Java parity values.

The registry byte limit is not an 8 MiB RAM guarantee: typed containers and
response clones add overhead. Invocation owners, waiters, connection acceptance,
ingress drain and retained outcomes now have explicit bounds, but the figures
are logical estimates, not measured RSS. See the [M1 baseline](footprint-m1-baseline.md);
its small-payload measurements are not worst-case memory guarantees for M2.

## Independent M2 Task 2a acceptance

The final reviewed workspace passed 86 control-plane test functions, including
40 original fixture cases and four independent callback regressions; 54 CLI
contracts plus the two explicit real-server CLI integrations; and 39 xtask tests.
Format, Clippy with warnings denied, 52 Python inventory tests, and source hashes
passed. Feature-specific metadata and composed OpenAPI checks also passed.
The current debug build passed three real HTTPS cases, three unchanged Rust SDK
cases, and three real Python SDK cases with callbacks acknowledged 204.
All 262 SDK source hashes and the original fixture file stayed unchanged.

Independent review corrected logical-versus-physical quota ownership, compact
status/header preservation (including the zero sentinel), nullable error fields,
and the retained header map's allocation allowance. Details and remaining limits
are in [callback acceptance](callback-progress.md). The measured release artifact
and 9.10 MiB median RSS baseline remain M1 evidence; this increment has not yet
been given a release footprint claim.
