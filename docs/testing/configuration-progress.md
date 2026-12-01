# M2 Task 5b3a — startup inputs for existing numeric mechanisms

Date: 2026-12-02. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

Status: **5b3a independently accepted.** Task 5b3 (all
recognized configuration inputs) and M2 remain open. This increment maps only
the twenty canonical keys whose mechanisms already exist in the Rust core. No
footprint claim is made.

## Current 20-key mapping

The canonical environment spellings are exactly those frozen in
`tests/contracts/m2-scenarios.json`. The historical `rustM1` fields in that
72-key inventory are unchanged; they describe the M1 state, not this increment.

| Canonical property | Environment | Effective Rust field | Normalization / validation |
|---|---|---|---|
| `server.port` | `SERVER_PORT` | `api_listen` port | Java `Integer`; `0..=65535`, `0` = ephemeral; changes only the port of the loopback default address |
| `management.server.port` | `MANAGEMENT_SERVER_PORT` | `management_listen` port | Same as `server.port` |
| `nanofaas.registry.path` | `NANOFAAS_REGISTRY_PATH` | `catalog_path` | CLI path wins over the environment; explicit path plus volatile mode is rejected |
| `nanofaas.metrics.profile` | `NANOFAAS_METRICS_PROFILE` | `metrics_profile` | Java `String.trim` (chars `<= U+0020`) then `Locale.ROOT` uppercase; `basic`/`soak`; `advanced` is explicitly unavailable |
| `nanofaas.execution-store.max-keys` | `NANOFAAS_EXECUTIONSTORE_MAXKEYS` | `max_keys` | Java `long`; nonpositive -> `100000`; checked `usize` conversion |
| `nanofaas.execution-store.max-outcomes` | `NANOFAAS_EXECUTIONSTORE_MAXOUTCOMES` | derives `outcome_bytes` only | Java `long`; nonpositive -> `100000`; **no outcome count cap**; checked derivation |
| `nanofaas.execution-store.max-outcome-bytes` | `NANOFAAS_EXECUTIONSTORE_MAXOUTCOMEBYTES` | `outcome_bytes` | Java `long`; nonpositive derives `max-outcomes x 116`; an explicit positive budget ignores `max-outcomes`; checked arithmetic |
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
accepted for these twenty keys, together with `--server.port` and
`--management.server.port`. All pre-existing Rust flags remain accepted with
their previous strict semantics.

## Precedence and source selection

- Command line (last occurrence wins, including the existing Rust aliases) >
  environment > defaults. A malformed environment value for a property the
  command line set is never parsed: for example, `SERVER_PORT=invalid` and
  `NANOFAAS_EXECUTIONSTORE_MAXKEYS=invalid` are ignored when the matching CLI
  inputs are present.
- Within the command line, the last occurrence wins across aliases:
  `--nanofaas.execution-store.max-keys=9 --max-keys 7` yields `7`, while
  `--max-keys 7 --nanofaas.execution-store.max-keys=0` yields `100000`.
- Existing Rust flags stay strict and are never Java-normalized:
  `--max-keys 0` is rejected, whereas the canonical `max-keys=0` becomes
  `100000`.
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

## Normalization and overflow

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

## Unsupported in this increment

These inventory keys remain explicitly unsupported and fail closed with the
property name and the next area. They are not silently accepted and are not a
permanent scope cut:

- Duration/retry/ttl: `nanofaas.retry.initial-backoff`,
  `nanofaas.retry.max-backoff`, `nanofaas.execution-store.ttl`,
  `nanofaas.execution-store.sync-ttl`, `nanofaas.execution-store.max-lifetime`,
  `nanofaas.registry.restore-retry-interval` (next configuration delivery / M4).
- Function defaults: `nanofaas.defaults.timeout-ms`,
  `nanofaas.defaults.concurrency`, `nanofaas.defaults.queue-size`,
  `nanofaas.defaults.max-retries`.
- Rate limiting: `nanofaas.rate.max-per-second` (M2/M3).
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

Codex independently repeated the workspace, lint, formatting and inventory
checks below after reviewing the implementation. Real CLI (2), TLS (3),
unchanged Rust SDK (3), Python SDK with callback/retry/idempotency (3), and
metadata/OpenAPI (4) checks also passed. All 262 SDK hashes are unchanged.
The final OpenAPI update was verified in core (3) and core+metadata (4). See
[review findings and evidence](../reviews/2026-12-02-configuration-inputs.md).

Local, offline, pinned toolchain (`1.100.1`):

```
cargo test -p nanofaas-control-plane --test configuration_inputs_review --locked --offline
# 9 passed

cargo test --workspace --locked --offline
# 388 passed, 2 ignored

cargo clippy --workspace --all-targets --locked --offline -- -D warnings
# passed

cargo fmt --all -- --check
# passed

python3 scripts/check_contract_inventory.py --source /home/michele/projects/nanofaas
# verified 40 contract case(s), 15 M2 scenario(s), 72 configuration key(s)

python3 -m unittest discover -s tests -p 'test_contract_inventory*.py'
# 52 tests passed
```

The independent review suite exercises real child processes, not only JSON
dumps:

- canonical environment values produce the expected effective configuration
  (including `0x7`, internal Java whitespace `"4 096"`, and derived
  `348` outcome bytes);
- CLI overrides a malformed lower-priority environment and does not touch the
  catalog;
- `--listen`/`--server.port` ordering preserves the address;
- a 96-byte ingress limit rejects invocation bodies with an empty `413` and
  rejects oversized registration/PATCH/callback JSON with the
  `CONTENT_TOO_LARGE` body;
- a 2 MiB ingress limit admits a 1 MiB-plus registration and callback;
- a 32 MiB ingress limit validates and raises the drain ceiling;
- Java `String.trim` and `Locale.ROOT` uppercase are used for the metrics
  profile, including long-s/dotless-i folding and NBSP/U+2003 rejection;
- empty nullable HTTP settings use defaults while primitive execution-store and
  capacity limits reject empty.

Unit coverage in `startup_input` (17 tests) and `spring_number` (2 tests)
covers every one of the twenty keys with defaults, environment overrides, CLI
overrides, precedence, normalization, overflow and unsupported diagnostics.

## Remaining limitations

- Task 5b3 is not complete: only the twenty existing mechanisms are mapped.
- No aggregate output/delivery byte budget is claimed (Task 5c).
- `max-input-references` is not implemented; its physical reader cap belongs to
  Task 5c.
- The Rust-only `max_registration_body_bytes` field remains as an internal
  provisional bound for programmatic `Config` values; canonical startup
  supersedes it with the ingress limit.
- The drain ceiling is a Rust-only bounded-read safety limit, not a Java
  property.
- No footprint or memory claim is made for this increment.
