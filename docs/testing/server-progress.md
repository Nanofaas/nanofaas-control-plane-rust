# Rust control-plane progress — Task 2a

Date: 2026-12-01. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Status: **partial M1 slice**. Task 2a delivers the first compilable Rust server,
a bounded in-memory EXTERNAL function registry, and startup/management
behaviour. Invocation dispatch and execution lifecycle are Task 2b and are not
implemented here; Task 2 is not complete.

## Workspace

- `crates/protocol` — JSON wire types only (`FunctionSpec`, `FunctionResponse`,
  nested resource/scaling/offload types, enums, error bodies).
- `crates/control-plane` — library plus the `nanofaas-control-plane` binary.
  No CLI crate, no module composition, no provider dependency, no invocation
  placeholder.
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

Management listener only:

- `GET /actuator/health`
- `GET /actuator/health/liveness`
- `GET /actuator/health/readiness`

All three answer `200` with `{"status":"UP"}`. The API listener does not expose
them, and `/healthz` is not served. `/actuator/prometheus` and `/openapi.yaml`
are deliberately absent (Task 4 / later), not advertised as working.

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

## Registry accounting

The in-memory registry is bounded by count and bytes. Byte accounting is
`serialized FunctionResponse length + 64 bytes` per entry
(`registry::retained_bytes`). This is a deliberate internal accounting estimate,
not an allocator measurement. Deleting an entry subtracts its exact recorded
bytes, so capacity is released. Tests verify count/byte rejection and release,
including a concurrent duplicate-registration race.

## Tests run locally

Committed integration tests (real TCP listeners on `127.0.0.1:0`, real child
processes):

- `crates/control-plane/tests/external_contract.rs` loads the fixture corpus
  and runs the **15 applicable management cases** (register/get/list/delete)
  out of the current 40 cases. It uses `expectedForM1` where a deviation exists,
  otherwise the Java `expected`; it asserts status, required/forbidden headers,
  JSON subsets, absent pointers, dynamic fields, and FunctionResponse null
  omissions. Fixture functions are created through HTTP registration.
- `crates/control-plane/tests/registry_management.rs` covers defaults/omissions,
  EXTERNAL scaling pass-through, resource echo with the source numeric shape,
  malformed input, capability refusals, concurrent duplicate registration,
  count capacity, byte capacity/release, registration body limit, and
  management-only health.
- `crates/control-plane/tests/process_lifecycle.rs` covers missing flag,
  `--catalog-path` refusal, `NANOFAAS_REGISTRY_PATH` refusal, `--help`, custom
  ports, health, SIGTERM exit, and volatile-catalog restart.

Commands:

```
cargo test --workspace --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
```

After independent review: 20 integration tests passed (1 fixture test, 12 registry
tests, 7 process tests), formatting clean, clippy clean. RED evidence and the
agent evidence is recorded in `.local/task2a-tests.txt`; independent regression
evidence is in `.local/task2a-review-{red,green}.txt` (not committed).

Review corrected decimal CPU precision loss, silent unsupported runtime environment
inputs, and missing validation that attempt timeout budgets stay below 30 minutes.
Serde preserves number precision before digit validation. The supported Rust floor
is the tested 1.100.1, not an unverified 1.85. Process tests also clean up their
child on assertion failure.

## Known gaps (explicit)

- Invocation (`:invoke`), enqueue (`:enqueue`), execution status, idempotency,
  retries, callbacks and real EXTERNAL dispatch are **not implemented**. Task 2b
  adds dispatch, status, enqueue refusal and explicit idempotency/callback refusals;
  full retries/idempotency/callback behavior remains M2. Task 2 is not complete.
- `PATCH /v1/functions/{name}` and replica routes are M2/M4; they are absent,
  not stubbed as success.
- Catalog persistence, restart recovery and pending removal are not
  implemented; M1 is volatile and refuses persistent configuration.
- `/actuator/prometheus` and `/openapi.yaml` are deferred; no fake metrics or
  advertised endpoints exist.
- CLI is Task 3; no CLI crate or commands exist.
- No Java runtime comparison was executed locally. Fixture expectations were
  read from the pinned Java sources/tests, not produced by running Java.
- Jackson coercion and nullable collection-element behaviour are not fully
  emulated; typed Serde parsing rejects values that Java Jackson might coerce.
  This is a remaining compatibility gap for M2, not verified parity.
- The registry limits (1024 functions, 8 MiB, 1 MiB body) are provisional
  experimental bounds, not Java parity values.

The registry byte limit is not an 8 MiB RAM guarantee: typed containers and
response clones add overhead. Bounds on incoming connections, invocation owners
and shutdown drain time are required in Task 2b before the first load measurement.
