# Rust control-plane progress — Tasks 2a/2b/2c

Date: 2026-12-01. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Status: **partial M1 slice**. Task 2a delivered the first compilable Rust
server, a bounded in-memory EXTERNAL function registry, and startup/management
behaviour. Task 2b adds the HTTP invocation surface, EXTERNAL dispatch and
input/response validation. Task 2c adds the bounded execution lifecycle and real
lifecycle/capacity tests (S1, S3–S7) plus conservative outcome-retention
accounting. Task 2 is independently verified. Module composition and footprint measurement
remain pending before M1 can be accepted.

## Workspace

- `crates/protocol` — JSON wire types only (`FunctionSpec`, `FunctionResponse`,
  nested resource/scaling/offload types, enums, error bodies).
- `crates/control-plane` — library plus the `nanofaas-control-plane` binary.
  It now contains the invocation admission/dispatch/retention module
  (`src/invocation.rs`); a separate CLI crate, no module composition, no provider
  dependency.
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
| `experimental_in_memory` | `false` | Must be enabled explicitly |

These limits are experimental bounds for M1. They are not asserted as Java
values and can be revisited after measurement.

Startup:

- `--experimental-in-memory` is required; without it the process exits non-zero
  before binding either port.
- `--listen ADDR` and `--management-listen ADDR` accept socket addresses
  (defaults above); `--listen=ADDR` forms are accepted too.
- `--help` prints usage and exits zero.
- `--catalog-path` is rejected explicitly: persistent catalogs are not
  implemented in M1.
- Unknown flags and positional arguments are rejected before binding.
- All `NANOFAAS_*` runtime configuration inputs are rejected before binding:
  the slice does not implement them yet. The sole exception is
  `NANOFAAS_JAVA_ROOT`, a development-only reference path that has no runtime effect.
- Both listeners are bound before either serves. If either bind fails, no
  server starts.
- With the flag, startup writes a stderr warning that the registry is volatile
  and lost on restart.
- SIGTERM/SIGINT trigger graceful shutdown of both servers and a zero exit.

No Spring runtime configuration is emulated.

## HTTP surface implemented

API listener:

- `POST /v1/functions` — register an EXTERNAL function.
- `GET /v1/functions` — list registered functions.
- `GET /v1/functions/{name}` — get one function.
- `DELETE /v1/functions/{name}` — delete one function.
- `POST /v1/functions/{name}:invoke` — admit, dispatch and wait for one EXTERNAL
  invocation; returns the Java-shaped invocation envelope.
- `POST /v1/functions/{name}:enqueue` — binds the body, then `501` because no
  async-queue module is loaded.
- `GET /v1/executions/{execution_id}` — retained execution status.
- `POST /v1/internal/executions/{execution_id}:complete` — binds
  `InvocationResult` (malformed body `400`, wrong media type `415`), then `501`
  for the unimplemented callback capability. No callback mutation occurs.

Management listener only:

- `GET /actuator/health`
- `GET /actuator/health/liveness`
- `GET /actuator/health/readiness`

All three answer `200` with `{"status":"UP"}`. The API listener does not expose
them, and `/healthz` is not served. `/actuator/prometheus` is management-only;
see [configuration and ownership metrics](observability-progress.md).
`/openapi.yaml` remains pending Task 4 integration.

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
- Valid requests requiring unimplemented M1 capabilities are refused before
  registry mutation with `501` and
  `{"error":"PORTING_CAPABILITY_UNAVAILABLE","message":"Capability unavailable in experimental M1","capability":"..."}`:
  non-EXTERNAL (including omitted mode) → `execution-mode`; effective
  `maxRetries > 0` (including the Java default 3) → `retry`.
  Malformed input is validated first.
- Duplicate registration → `409 FUNCTION_ALREADY_EXISTS`, checked and inserted
  atomically under the registry lock.
- Registry count or byte capacity exhaustion → `503 SERVICE_UNAVAILABLE`.
- Missing get/delete → `404` with JSON `FUNCTION_NOT_FOUND`; delete success →
  `204` with an empty body.
- Registration body is bounded by Axum's body limit; oversize → `413`.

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

The in-memory registry is bounded by count and bytes. Byte accounting is
`serialized FunctionResponse length + 64 bytes` per entry
(`registry::retained_bytes`). This is a deliberate internal accounting estimate,
not an allocator measurement. Deleting an entry subtracts its exact recorded
bytes, so capacity is released. Tests verify count/byte rejection and release,
including a concurrent duplicate-registration race.

## Execution lifecycle and retention (Task 2c)

- Caller wait and detached dispatch are independent. A waiter timeout returns
  `408` with the compact timeout envelope while the execution keeps its
  execution/input/concurrency ownership; a caller disconnect releases only the
  waiter reservation. Capacity is released once by the `ExecutionOwnership` RAII
  guard when dispatch ends.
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
  twice (key plus index), and optional error-string capacities plus slack.
  All M1 stored outcomes are compact, with no output/header/encoding payload;
  generic payload accounting is deferred until M2 actually retains keyed outcomes.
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
  before the capability refusal (malformed/null/empty `400`, wrong media type
  `415`, valid body `501`).
- `crates/control-plane/tests/shutdown_review.rs` pins that shutdown closes an
  incomplete request connection before returning.
- `crates/control-plane/tests/registry_management.rs` covers defaults/omissions,
  EXTERNAL scaling pass-through, resource echo with the source numeric shape,
  malformed input, capability refusals, concurrent duplicate registration,
  count capacity, byte capacity/release, registration body limit, and
  management-only health.
- `crates/control-plane/tests/process_lifecycle.rs` covers missing flag,
  `--catalog-path` refusal, `NANOFAAS_REGISTRY_PATH` refusal, `--help`, custom
  ports, health, SIGTERM exit, and volatile-catalog restart.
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

Current independent local result: `cargo test --workspace --locked` passes
**61 control-plane test functions** (10 invocation unit tests, 1 fixture runner
executing 40 M1 cases, 12 registry tests, 7 process tests, 1 input-shape test,
3 response-whitespace tests, 1 callback test, 1 shutdown test, 20
lifecycle/capacity tests, 5 observability tests) and **54 CLI contract tests**.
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

- `:invoke` dispatch, execution status, `:enqueue` refusal and explicit
  idempotency/callback refusals are implemented. Idempotency-key presence is
  refused with `501`; retries, callback mutation and the full callback
  lifecycle remain M2. Task 2 is not complete.
- S2 (keyed late-callback/idempotency lifecycle) remains M2 and is not
  implemented. Module composition and footprint measurement remain pending;
  Task 2 is not complete.
- `PATCH /v1/functions/{name}` and replica routes are M2/M4; they are absent,
  not stubbed as success.
- Catalog persistence, restart recovery and pending removal are not
  implemented; M1 is volatile and refuses persistent configuration.
- `/openapi.yaml` awaits Task 4. Prometheus and effective config dump are verified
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
are logical estimates, not measured RSS. Module composition and footprint
measurement remain pending.
