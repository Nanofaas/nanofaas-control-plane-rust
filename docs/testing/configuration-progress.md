# M2 Tasks 5b3a–5b3c1 — numeric inputs, durations and global rate limit

Date: 2026-12-02. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

Status: **5b3a, 5b3b and 5b3c1 independently accepted.** Task 5b3 (all recognized configuration inputs) and M2
remain open. This increment maps twenty-six canonical keys whose mechanisms
already exist in the Rust core. No footprint claim is made.

## Current 26-key mapping

The canonical environment spellings are exactly those frozen in
`tests/contracts/m2-scenarios.json`. The historical `rustM1` fields in that
72-key inventory are unchanged; they describe the M1 state, not this increment.

| Canonical property | Environment | Effective Rust field | Normalization / validation |
|---|---|---|---|
| `server.port` | `SERVER_PORT` | `api_listen` port | Java `Integer`; `0..=65535`, `0` = ephemeral; changes only the port of the loopback default address |
| `management.server.port` | `MANAGEMENT_SERVER_PORT` | `management_listen` port | Same as `server.port` |
| `nanofaas.registry.path` | `NANOFAAS_REGISTRY_PATH` | `catalog_path` | CLI path wins over the environment; explicit path plus volatile mode is rejected |
| `nanofaas.metrics.profile` | `NANOFAAS_METRICS_PROFILE` | `metrics_profile` | Java `String.trim` (chars `<= U+0020`) then `Locale.ROOT` uppercase; `basic`/`soak`; `advanced` is explicitly unavailable |
| `nanofaas.rate.max-per-second` | `NANOFAAS_RATE_MAXPERSECOND` | `rate_max_per_second: i32` | Java `int`; no normalization; zero and negative are valid and refuse invocations at admission; global fixed epoch-second window |
| `nanofaas.execution-store.max-keys` | `NANOFAAS_EXECUTIONSTORE_MAXKEYS` | `max_keys` | Java `long`; nonpositive -> `100000`; checked `usize` conversion |
| `nanofaas.execution-store.max-outcomes` | `NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES` | derives `outcome_bytes` only | Java `long`; nonpositive -> `100000`; **no outcome count cap**; checked derivation |
| `nanofaas.execution-store.max-outcome-bytes` | `NANOFAAS_EXECUTIONSTORE_MAXOUTCOMEBYTES` | `outcome_bytes` | Java `long`; nonpositive derives `max-outcomes x 116`; an explicit positive budget ignores `max-outcomes`; checked arithmetic |
| `nanofaas.execution-store.ttl` | `NANOFAAS_EXECUTIONSTORE_TTL` | `ttl: Duration` | Boot converter; empty -> `null` -> `5m`; zero/negative -> `5m`; positive exact; must fit Java `IdempotencyStore.toNanos` (`i64` nanoseconds) |
| `nanofaas.execution-store.sync-ttl` | `NANOFAAS_EXECUTIONSTORE_SYNCTTL` | `sync_outcome_ttl: Duration` | Boot converter; empty -> `null` -> `30s`; zero/negative -> `30s`; then clamped to `ttl` at full precision |
| `nanofaas.execution-store.max-lifetime` | `NANOFAAS_EXECUTIONSTORE_MAXLIFETIME` | `max_lifetime: Duration` | Boot converter; empty -> `null` -> `30m`; zero/negative -> `30m`; positive exact; must fit Java `IdempotencyStore.toNanos` |
| `nanofaas.retry.initial-backoff` | `NANOFAAS_RETRY_INITIALBACKOFF` | `retry_initial_backoff: Duration` | Boot converter; empty -> `null` -> `100ms`; zero/negative rejected; must be `<=` max |
| `nanofaas.retry.max-backoff` | `NANOFAAS_RETRY_MAXBACKOFF` | `retry_max_backoff: Duration` | Boot converter; empty -> `null` -> `2s`; zero/negative rejected; must be `>=` initial |
| `nanofaas.invocation-capacity.ingress-body-bytes` | `NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES` | `ingress_body_bytes`, global JSON codec | Java `long`; positive; `<= i32::MAX`; applies to invocation, registration, PATCH and callback JSON readers |
| `nanofaas.invocation-capacity.executions-global` | `NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSGLOBAL` | `executions_global` | Java `long`; positive |
| `nanofaas.invocation-capacity.executions-per-function` | `NANOFAAS_INVOCATIONCAPACITY_EXECUTIONSPERFUNCTION` | `executions_per_function` | Java `long`; positive; `<=` global |
| `nanofaas.invocation-capacity.canonical-input-bytes-global` | `NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESGLOBAL` | `input_bytes_global` | Java `long`; positive |
| `nanofaas.invocation-capacity.canonical-input-bytes-per-function` | `NANOFAAS_INVOCATIONCAPACITY_CANONICALINPUTBYTESPERFUNCTION` | `input_bytes_per_function` | Java `long`; positive; `<=` global |
| `nanofaas.invocation-capacity.waiters-global` | `NANOFAAS_INVOCATIONCAPACITY_WAITERSGLOBAL` | `waiters_global` | Java `long`; positive |
| `nanofaas.invocation-capacity.waiters-per-function` | `NANOFAAS_INVOCATIONCAPACITY_WAITERSPERFUNCTION` | `waiters_per_function` | Java `long`; positive; `<=` global |
| `nanofaas.invocation-capacity.retained-input-max-depth` | `NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXDEPTH` | `retained_input_max_depth` | Java `int`; positive |
| `nanofaas.invocation-capacity.retained-input-max-container-entries` | `NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXCONTAINERENTRIES` | `retained_input_max_entries` | Java `int`; positive |
| `nanofaas.invocation-capacity.retained-input-max-visited-nodes` | `NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXVISITEDNODES` | `retained_input_max_nodes` | Java `int`; positive |
| `nanofaas.invocation-capacity.retained-input-max-bytes-per-execution` | `NANOFAAS_INVOCATIONCAPACITY_RETAINEDINPUTMAXBYTESPEREXECUTION` | `retained_input_max_bytes` | Java `long`; positive; `<= canonical-input-bytes-per-function` |
| `nanofaas.http-client.max-in-memory-size-mb` | `NANOFAAS_HTTPCLIENT_MAXINMEMORYSIZEMB` | `max_response_body_bytes` | Java nullable `Integer`; empty -> default; nonpositive -> `16`; `MiB x 1,048,576` checked |
| `nanofaas.http-client.max-idle-time-ms` | `NANOFAAS_HTTPCLIENT_MAXIDLETIMEMS` | `http_pool_idle_timeout_ms` | Java nullable `Integer`; empty -> default; nonpositive -> `30000` |

The canonical CLI forms `--<property>=value` and `--<property> value` are
accepted for these twenty-six keys, together with `--server.port` and
`--management.server.port`. All pre-existing Rust flags remain accepted with
their previous strict semantics.

## Precedence and source selection

- Command line (last occurrence wins, including the existing Rust aliases) >
  environment > defaults. A malformed environment value for a property the
  command line set is never parsed: for example, `SERVER_PORT=invalid`,
  `NANOFAAS_EXECUTIONSTORE_MAXKEYS=invalid` or
  `NANOFAAS_EXECUTIONSTORE_TTL=invalid` are ignored when the matching CLI
  inputs are present.
- Within the command line, the last occurrence wins across aliases:
  `--nanofaas.execution-store.max-keys=9 --max-keys 7` yields `7`, while
  `--max-keys 7 --nanofaas.execution-store.max-keys=0` yields `100000`.
  Likewise `--nanofaas.execution-store.ttl=2s --ttl-ms=1234` yields
  `1234 ms`, and the reverse order yields `2 s`.
- Existing Rust flags stay strict and are never Java-normalized:
  `--max-keys 0` is rejected, whereas the canonical `max-keys=0` becomes
  `100000`. `--ttl-ms`, `--retry-initial-backoff-ms` and
  `--retry-max-backoff-ms` remain strict positive millisecond aliases; they
  mark the matching canonical property explicit so a malformed environment
  value is not parsed.
- `SERVER_PORT` changes only the port of the existing loopback default address.
  It never widens the bind address. A full `--listen ADDR` overrides it.
  `--server.port` preserves the current address when only the port is set, and
  `--listen`/`--server.port` combinations follow argument order.
- Ports are validated before bind: `0` is valid (ephemeral); negative,
  out-of-range or unparsable values fail startup.
- `--experimental-in-memory` rejects an explicit catalog path from either
  `--catalog-path`/`--nanofaas.registry.path` or `NANOFAAS_REGISTRY_PATH`.
- `--dump-config` parses, normalizes and validates without creating or reading
  the catalog and without binding either socket.

## Duration conversion

The five duration inputs use the actual Spring Boot 4.2.0
`StringToDurationConverter` grammar and the JDK `Duration.parse` it delegates
to. The committed 58-case oracle in `tools/java-oracles/duration-corpus.json`
was executed against `spring-boot-4.2.0.jar` on Temurin 25.0.5.1+2. A second
134-case review corpus (`duration-review-corpus.json`) extends it without
modifying the original; both are checked by Rust unit tests. They are
converter-level evidence, not a full Spring Binder or property-source test.

- An empty source converts to `null`; no whitespace is trimmed. A
  whitespace-only source is rejected.
- `SIMPLE`: `^([+-]?\d+)([a-zA-Z]{0,2})$`, a signed `long` integer with an
  optional case-insensitive `ns`/`us`/`ms`/`s`/`m`/`h`/`d` suffix; an absent
  suffix means milliseconds. `1.5s` and `1.5ms` are rejected.
- `ISO8601`: `^[+-]?[pP].*$` delegated to the JDK `PnDTnHnMn.nS` grammar,
  including signed components, `,` or `.` as the decimal separator, and zero
  to nine fractional-second digits. `PT1.5S` is valid; `PT1.1234567890S` is
  not. A bare `P`, `PT`, `P1DT`, `P1W` and `P1M` are rejected.
- Parsing keeps a signed total in nanoseconds so normalization can distinguish
  absent, nonpositive and positive values. The JDK `long` component
  multiplication, intermediate `addExact` grouping and `Long.MIN_VALUE`
  negation overflow rules are enforced; malformed or out-of-range input fails
  startup without panicking. Precision is preserved through nanoseconds.

## Normalization and overflow

- `ExecutionStoreProperties`: absent/empty or nonpositive `ttl`,
  `sync-ttl` and `max-lifetime` use `5m`, `30s` and `30m`. `sync-ttl` is
  clamped to `ttl` at full precision. `ttl` and `max-lifetime` must fit Java
  `IdempotencyStore.toNanos` (`i64` nanoseconds), matching the actual Java
  constructor's `Duration.toNanos()`; one nanosecond above that bound fails
  startup. A huge `sync-ttl` is clamped first, so it is accepted when the
  effective clamped value fits.
- `RetryProperties`: absent/empty values use `100ms` and `2s`; zero or
  negative values and `max < initial` fail startup. Retry delays are not
  bounded by the execution store's nanosecond limit: the existing
  `RetryBackoff` works on seconds plus nanoseconds and treats an
  unrepresentable monotonic due time as "never".
- `Config::normalized` performs the `sync-ttl <= ttl` clamp on native
  `Duration` values. The five internal fields are `ttl`, `sync_outcome_ttl`,
  `max_lifetime`, `retry_initial_backoff` and `retry_max_backoff`; there is no
  duplicate millisecond state.
- `--dump-config` serializes those fields as native Serde
  `{"secs": N, "nanos": N}` objects under the same names. The historical
  `*_ms` names are not emitted for them. The experimental Rust `Config`/dump
  remains an internal interface, not an SDK contract.
- `FunctionSpecResolver` deliberately compares the attempt budget with
  `max_lifetime.toMillis()` (floor): `PT0.001000001S` floors to `1 ms`, so a
  `1 ms` function budget is rejected. Lifecycle and retention use the exact
  `Duration`, not the floored milliseconds.
- Retained outcomes and idempotency bindings use Caffeine 3.3.1 variable
  expiration, whose `BoundedLocalCache.MAXIMUM_EXPIRY` caps the physical
  retention at `Long.MAX_VALUE >> 1` nanoseconds. The requested/normalized
  values remain exact in the configuration dump; only the deadline is capped,
  matching the actual cache. In-flight execution lifetime uses fixed
  `expireAfterWrite` and is deliberately not capped to that half-`long`
  horizon. A checked deadline that still cannot be represented on the
  monotonic clock is stored as `None` and retained until the byte/count budget
  evicts it rather than panicking; this safety path does not change normal
  retention.
- `ExecutionStoreProperties`: nonpositive `max-keys` and `max-outcomes` use
  `100000`. A nonpositive `max-outcome-bytes` derives
  `normalized max-outcomes x 116` with checked `i64` arithmetic; a positive
  explicit budget ignores `max-outcomes`. There is no outcome count cap.
- `HttpClientProperties`: nullable `Integer` fields convert an empty source to
  `null` and apply the constructor default. Nonpositive `max-in-memory-size-mb`
  becomes `16` and nonpositive `max-idle-time-ms` becomes `30000`. A
  whitespace-only source is not empty to Spring's converter and is rejected.
- `InvocationCapacityProperties`: every limit is strict and positive; the
  per-function pairs are checked; `ingress-body-bytes` must fit `i32::MAX`; and
  `retained-input-max-bytes-per-execution` must not exceed the per-function
  canonical-input budget. No value is silently clamped.
- Java numeric conversion is shared with the accepted header binding
  (`spring_number`): all Java whitespace is removed, `0x`/`0X`/`#` select
  `Integer.decode`/`Long.decode`, decimal parsing uses `parseInt`/`parseLong`,
  and overflow or malformed input fails startup. Target `i32`/`i64` ranges are
  checked before any `usize` conversion.
- The Rust-only drain ceiling has no canonical input. The startup layer raises
  the derived drain default to at least the effective ingress limit, so a valid
  32 MiB ingress is readable. An explicitly constructed incompatible drain
  still fails `Config::validate`; reads remain bounded.

## Global JSON codec

Pinned Java `InvocationCapacityConfiguration` applies the canonical ingress
limit to the global JSON codecs, not only to the invocation filter. The
canonical startup layer therefore maps `ingress-body-bytes` onto the existing
Rust-only `max_registration_body_bytes` field, which gates registration, PATCH
and callback JSON readers:

- Registration and PATCH body-limit rejections return the Spring 7.1
  `ContentTooLargeException` controller-advice body
  `{"error":"CONTENT_TOO_LARGE","message":"Request error"}`.
- Callback body-limit rejections return the same JSON body.
- Invocation and enqueue oversized bodies keep their distinct empty `413` from
  the invocation filter.
- A programmatic `Config` that does not pass through the startup-input layer
  keeps its historical registration bound; the canonical startup path
  supersedes it with the ingress limit.

## Global rate limiter (Task 5b3c1)

`nanofaas.rate.max-per-second` / `NANOFAAS_RATE_MAXPERSECOND` is a signed Java
`int`, default `1_000_000`. The canonical CLI forms and the existing
CLI > environment > default precedence apply; a malformed environment value is
never parsed when the CLI set the property, and the last CLI occurrence wins.
Zero and negative values are valid configuration: they refuse invocations and
do not fail startup. They are deliberately excluded from the positive-capacity
validation.

The limiter is one GLOBAL fixed epoch-second window shared by every function,
not a per-function limit, token bucket or sliding window. A native mutex-guarded
window/count pair is the equivalent of the source's packed CAS state:

- a rollover happens only when `now > window`; a retrograde clock is not a
  rollover and does not reset the count;
- a fresh window stores count 1 before deciding, so a nonpositive limit refuses
  the request but leaves the count at 1; raising the limit within that window
  still refuses at limit 1 and admits only when it exceeds 1;
- a same-window refusal leaves the count unchanged;
- the effective limit and the epoch-second clock are read once per decision;
- count arithmetic is bounded by `i32::MAX`, so the increment cannot overflow.

The production clock is `SystemTime` epoch seconds. Deterministic unit tests
drive window boundaries, rollback, nonpositive fresh windows and concurrent
contention without sleeping across real second boundaries. The executed pinned
Java `RateLimiter` probe is reproduced byte for byte by
`tests/support/rate_clock_review.rs`; it is a class-level clock/contention
probe, not a full Java HTTP server.

HTTP scope is only `POST /v1/functions/{name}:invoke` and
`POST /v1/functions/{name}:enqueue`, including a percent-encoded colon.
Registration, list, get, delete, callback, management and health routes are
unaffected. The decision happens before catalog lookup and JSON parsing, so an
admitted decision is consumed even when the JSON is malformed or the function is
missing. The source filters are outer to the controller; the existing catalog
fail-closed checks still run before any dispatch or mutation.

Path matching follows the executed pinned Spring 7.1 `PathPattern` probe in
`tools/java-oracles/InvocationPathProbe.java`, not a guessed segment rule:

- the mixed capture-plus-literal segment `{name}:invoke` uses the `(.*)`
  capture, so `/v1/functions/:invoke` and `/v1/functions/%3Ainvoke` match with an
  empty captured name and are rate-refused like any other invocation;
- literal matrix parameters are stripped from each RAW path segment before
  percent-decoding and matching: `foo:invoke;v=1` matches name `foo`, and
  `v1;v=1/functions/...` matches the literal `v1` base segment;
- a semicolon in the middle of a raw segment is also a matrix separator:
  `foo;bar:invoke` has segment value `foo`, so the `:invoke` suffix is absent and
  the path is not an invocation route;
- an encoded `%3B` is not a matrix separator: `foo%3Bbar:invoke` matches name
  `foo;bar`, and `%2F` decodes inside the captured name;
- the query string is preserved unchanged; a semicolon there is never stripped.

The native implementation normalizes the API request URI before the inner Axum
router matches it, using the existing `tower::ServiceExt::map_request` and
`http::Uri`/`PathAndQuery` types. It allocates only when a raw path segment
contains a literal semicolon, leaves encoded semicolons and the query alone, and
leaves an unrebuildable URI untouched rather than panicking. This closes an
existing API path-compatibility gap uncovered by the filter port; it is
source-derived from the pinned matcher, not a custom routing framework.

A refused request drains its body without collecting JSON or payload bytes,
within the ingress bound. The first overflowing frame stops the drain and yields
the outer ingress filter's empty 413; a declared `Content-Length` above the
ingress limit is also 413 before rate admission. A fully drained refusal is an
empty 429 with `Retry-After: 1`; a malformed transport body follows the existing
explicit 400 path and never panics. Retries and internal callbacks are not HTTP
invoke/enqueue requests and never consume the quota. No new runtime dependency
or generic filter framework is introduced.

## Unsupported in this increment

These inventory keys remain explicitly unsupported and fail closed with the
property name and the next area. They are not silently accepted and are not a
permanent scope cut:

- Provider reconciliation: `nanofaas.registry.restore-retry-interval` (M4).
- Function defaults: `nanofaas.defaults.timeout-ms`,
  `nanofaas.defaults.concurrency`, `nanofaas.defaults.queue-size`,
  `nanofaas.defaults.max-retries`.
- Outbound pool policy: `nanofaas.http-client.connect-timeout-ms`,
  `max-connections`, `pending-acquire-max-count`,
  `pending-acquire-timeout-ms`, `max-life-time-ms`, `eviction-interval-ms`,
  `inactive-pool-dispose-interval-ms`, `pool-inactivity-ms`.
- Physical reader ownership: `nanofaas.invocation-capacity.max-input-references`
  (Task 5c).
- Provider/queue/modules: `nanofaas.scheduler.strategy`,
  `nanofaas.deployment.*`, `nanofaas.admin.runtime-config.enabled`,
  `nanofaas.p2p.*`, `nanofaas.k8s.*`, `nanofaas.scaling.*`, `sync-queue.*`.
- Spring/JVM: `spring.*`, `server.ssl.enabled`, `logging.*`,
  `JAVA_TOOL_OPTIONS`, `JDK_JAVA_OPTIONS`. Generic tool variables such as
  `JAVA_HOME` and `PATH` are not rejected. `NANOFAAS_JAVA_ROOT` remains the
  development-only reference path.

Unknown `NANOFAAS_*` inputs keep the existing fail-closed diagnostic.

## Evidence actually run

The implementer ran the following checks locally, offline, on the pinned
toolchain (`1.100.1`). The completed independent acceptance checks are recorded
below and in the linked review.

```
cargo test -p nanofaas-control-plane --lib boot_duration
# 8 passed; all 58 original and 134 review converter-oracle cases

cargo test -p nanofaas-control-plane --lib startup_input
# 21 passed

cargo test -p nanofaas-control-plane --lib resolve::tests
# 1 passed

cargo test -p nanofaas-control-plane --lib caffeine_expiry
# 1 passed; Caffeine 3.3.1 variable-expiry horizon

cargo test -p nanofaas-control-plane --test duration_inputs_review
# 5 passed (four independent tests plus the added store-range check)

cargo test --workspace --locked --offline
# 412 passed, 2 ignored

cargo clippy --workspace --all-targets --locked --offline -- -D warnings
# passed

cargo fmt --all -- --check
# passed

python3 scripts/check_contract_inventory.py --source /home/michele/projects/nanofaas
# verified 40 contract case(s), 15 M2 scenario(s), 72 configuration key(s)

python3 -m unittest discover -s tests -p 'test_contract_inventory*.py'
# 52 tests passed

python3 -m unittest tests.test_measure_orchestrator
# 8 tests passed, including historical/precise/invalid dump-shape coverage
```

The independent duration suite exercises real child processes and a real
server:

- canonical environment durations preserve nanoseconds and clamp `sync-ttl`
  exactly;
- legacy millisecond aliases override an invalid canonical environment and
  follow last-CLI-wins ordering;
- store defaults and strict retry rejection are distinguished;
- `max-lifetime = PT0.001000001S` still rejects a `1 ms` function attempt
  budget with `400`, because the resolver compares floored milliseconds;
- store durations one nanosecond above the Java `IdempotencyStore.toNanos`
  range fail startup, while a huge `sync-ttl` clamps to the valid `ttl` and a
  huge retry backoff remains accepted.

Deterministic unit coverage in `invocation.rs` and `idempotency.rs` checks
sub-millisecond lifetime/retention boundaries, exact retry durations, sweep
expiry at an exact `Instant`, the Caffeine variable-expiry cap, and the fixed
in-flight lifetime outlasting that variable horizon, without wall-clock
sleeps.

### Task 5b3c1 local checks

```
cargo test -p nanofaas-control-plane --lib rate
# 9 passed: six deterministic limiter tests plus the two independent
# Java-probe clock/contention comparisons (the pinned probe output is
# reproduced byte for byte) and the signed startup-input test

cargo test -p nanofaas-control-plane --lib startup_input
# 22 passed

cargo test -p nanofaas-control-plane --lib api::tests
# 4 passed: per-segment literal matrix stripping, encoded-semicolon
# preservation, query preservation and unchanged non-matrix URIs

cargo test -p nanofaas-control-plane --test rate_inputs_review
# 2 passed: signed process dump/precedence and zero-rate HTTP scope with
# empty captured names, literal/encoded matrix parameters, base-segment
# matrix parameters, ingress precedence, bounded chunked drain and keep-alive

cargo test -p nanofaas-control-plane --test rate_limit
# 8 passed: malformed JSON below the limit, percent-encoded enqueue,
# malformed transport 400 without panic, empty-name invocation matching,
# literal/encoded matrix-parameter semantics, query preservation, and
# default-rate LOCAL invocation

cargo test -p nanofaas-control-plane --test openapi_routes
# 3 passed

cargo test --workspace --locked --offline
# 445 passed, 2 ignored

cargo clippy --workspace --all-targets --locked --offline -- -D warnings
# passed

cargo fmt --all -- --check
# passed

python3 scripts/check_contract_inventory.py --source /home/michele/projects/nanofaas
# verified 40 contract case(s), 15 M2 scenario(s), 72 configuration key(s)
# with RateLimitWebFilter, InvocationPaths and their tests newly pinned

python3 -m unittest discover -s tests -p 'test_contract_inventory*.py'
# 52 tests passed
```

The deterministic limiter tests cover the limit/sixth-refusal and next-window
boundary, retrograde clocks, same-window refusal leaving the count unchanged,
fresh-window count 1 under nonpositive limits, raising a limit within the same
window, and concurrent admission never exceeding the limit. The independent
`rate_clock_review` module is a class-level clock/contention probe, not a full
Java HTTP server. The independent `InvocationPathProbe` oracle executes the
pinned Spring 7.1 `PathPattern` itself against the raw path matrix; its
expectations are covered by the process and HTTP regressions above. Neither
probe is a full Java control-plane server, and the real-process review is
likewise not an independent acceptance of this delivery.

## Remaining limitations

- Task 5b3 is not complete: twenty-six of the recognized inputs are mapped.
- No aggregate output/delivery byte budget is claimed (Task 5c).
- `max-input-references` is not implemented; its physical reader cap belongs to
  Task 5c.
- The Rust-only `max_registration_body_bytes` field remains as an internal
  provisional bound for programmatic `Config` values; canonical startup
  supersedes it with the ingress limit.
- The drain ceiling is a Rust-only bounded-read safety limit, not a Java
  property.
- Store durations above the Java `i64` nanosecond range are rejected at
  startup. Retry durations above that range remain accepted because the retry
  policy does not convert them to nanoseconds; an unrepresentable due time is
  treated as "never".
- No footprint or memory claim is made for this increment.

## Independent acceptance of 5b3b

Codex independently ran 412 workspace tests (0 failures, 2 ignored), the two
ignored real CLI tests, three HTTPS probes, three Rust SDK probes and three
Python SDK probes including callback/retry/idempotency. Fmt and clippy passed;
52 inventory tests and 8 measurement-orchestrator tests passed. OpenAPI was
then updated to increment `5b3b` and its three core plus four metadata-enabled
checks passed. All 262 tracked SDK hashes remain unchanged.

The original 58 converter cases are supplemented by an independent 134-case
corpus, also reproduced byte for byte with the actual Boot/JDK converter.
The independent fixed-lifetime regression verifies that live records survive
the variable-cache horizon and expire at their own exact boundary.
See [review and limits](../reviews/2026-12-02-duration-inputs.md).

## Independent acceptance of 5b3c1

Codex independently verified 445 workspace tests (zero failures, two ordinary
CLI ignores), both real CLI tests, three TLS cases, three unchanged Rust SDK
cases and three Python SDK cases with callbacks/retries/keyed replay. Fmt,
clippy, the source inventory and four metadata-enabled tests passed. All 262
SDK hashes are unchanged. The empty-capture routing regression was reproduced
RED and passed after the source-derived correction. See the
[review and residual validation gap](../reviews/2026-12-02-rate-limiter.md).
