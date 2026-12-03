# M3 queue admission metrics — progress evidence

Date: 2026-12-03. Source baseline `ce33c35`; queue plan `3b9dcf4`; verified
Java exporter oracle `966a821`. This is a usable observability increment, not
Task 4 completion or M3 closure. SDKs and the pinned Java tree were not
modified. No dependency, feature default, public policy or commit was added.

Independent acceptance is recorded in the [root review](../reviews/2026-12-03-queue-admission-metrics-root-review.md)
and [final verification](m3-queue-admission-metrics-verification.json).
Those results supersede the implementer candidate hashes below after the small
review corrections. No new release footprint is claimed.

## Delivered surface

Feature-gated by `async-queue`, exposed on `/actuator/prometheus`:

- Gauges `function_queue_depth`, `function_inFlight`,
  `function_dispatchable_backlog` for every active lifecycle-owned function,
  and `function_effective_concurrency` under `soak` only.
- Counters `function_admitted_total`, `function_refused_total`,
  `function_replayed_total` with `function` and `path` (`sync`/`async`)
  labels, emitted only for active lifecycle-owned names.
- `scheduler_active{strategy="per-function"}` from the registered strategy
  list and the engine's active strategy.
- A deleted function keeps its gauge names only while the engine still owns
  a pending, claimed or submitting reservation; physical HTTP ownership alone
  does not preserve them. Removed/re-registered generations reset counters,
  and a delayed retire notification for an old generation cannot erase the
  replacement's current counters.

The six counters are fixed cells (`admitted`, `refused`, `replayed`, each
`[u64; 2]` indexed sync/async) in `CapacityState`, behind its existing leaf
mutex. There is no separate metrics name map, manager, delete callback, Arc
reverse edge or lifecycle map. `record_queue_metric` mutates only an existing
active, lifecycle-owned current generation; it never creates an entry, so
standalone/unowned capacity and failed catalog mutations cannot create phantom
series. Cancelling a caller does not cancel an already-owned catalog transaction:
a later successful commit installs a real function with zero counters. Snapshot takes the capacity snapshot once and reads the
engine's maintained `reserved_by_function` clone once; it does not scan all
tickets per function. The snapshot is a multi-observation view, not an atomic
global snapshot.

Admission placement follows the verified Java call-site order:

- Queued admission is counted after the engine enqueue and before coordinator
  attach/start and key publication; a later `Closed` failure does not roll it
  back.
- Direct sync admission is counted after execution/input quota and waiter
  reservation, before the initial capacity lease, so a capacity refusal still
  counts admitted and is not counted refused.
- Replay is counted once per request before waiter reservation, using one
  request-local flag across the sync native relookup loop. Retries and
  callbacks are not admissions or replays.
- Refused is counted only for actual profile/engine queue-full and early-full
  paths. Execution/input/waiter quotas, disabled 501, busy-key 409, key-budget
  429 and initial queued-reader 500 are not counted refused.

Names, filtering and label escaping match the verified raw Prometheus
exposition oracle, including `function_inFlight` camel case, BASIC omitting
`function_effective_concurrency`, and backslash/quote/newline escaping with
Unicode preserved.

## Oracle and source limits

`tools/java-oracles/queue-metrics-export/` runs four unchanged production
classes (`WorkloadMetricsBinder`, `WorkloadMetricNames`, `WorkloadMetricsSource`,
`MetricsProfileConfiguration`) with real Micrometer 1.18.0 and Prometheus
1.10.0, 15 scrapes, byte-identical fresh replay. Counter/scheduler
registration is a driver fixture, not original `Metrics`/
`SchedulerConfiguration` execution. No Spring context, HTTP, timers or
concurrency behavior was exercised. Java `ADVANCED` remains an explicit
native residue: it is recognized but has no new native profile in this
increment.

## Implementer checks before independent review

All checks used the local locked/offline toolchain; no remote application
test, VM, image publish or infrastructure change.

- `cargo test --workspace --locked --offline --no-fail-fast` — passed:
  xtask 54 passed/2 ignored; control-plane lib 419 passed/1 ignored; all
  integration binaries passed.
- `cargo test -p nanofaas-control-plane --features async-queue --locked
  --offline --tests --no-fail-fast` — passed: lib 437 passed/1 ignored, all
  integration binaries passed, including `m3_queue_metrics` 10/10 real-HTTP
  tests and the fixed-counter lifecycle support tests.
- `cargo test -p nanofaas-control-plane --features async-queue,build-metadata
  --locked --offline --tests --no-fail-fast` — passed on rerun: lib 445
  passed/1 ignored and all integration binaries passed. The first full run hit
  a transient readiness timeout in
  `process_lifecycle::volatile_catalog_restart`; the isolated test passed and
  the full rerun was clean. The cause was not established: that harness did
  not include the child process output in readiness failures. Root review adds
  those diagnostics without increasing the timeout.
- `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`
  — passed.
- `cargo clippy -p nanofaas-control-plane --all-targets --features
  async-queue --locked --offline -- -D warnings` — passed.
- `cargo clippy -p nanofaas-control-plane --all-targets --features
  async-queue,build-metadata --locked --offline -- -D warnings` — passed.
- `cargo fmt --all -- --check` — passed.
- SDK hash: `python3 -I .local/check_sdk_hashes.py .local/sdk-before.json
  ../nanofaas` — `checked=262 changed=0 missing=0`.
- Root-owned checker against the final async binary:
  - `--case gauges-basic` — passed.
  - `--case gauges-soak` — passed.
  - `--case paths` — passed.
  - `--case queue-totals` was deliberately not run: it belongs to future
    aggregate-counter work, not this increment.

## Implementer candidate hashes (before root review)

| Artifact | SHA-256 |
| --- | --- |
| `crates/control-plane/src/api.rs` | `c1ba0e9dc3218ca72e4640b7251807a0d91bfb971677656649ac921a1a85ab0c` |
| `crates/control-plane/src/capacity.rs` | `97210678ba92318055468727b2888faa6320df574fbe4e25b7595ef2258bddd6` |
| `crates/control-plane/src/invocation.rs` | `f135047d2c55cf2038786b929f3c4472120a1c65734e847f309aa968c773a2f7` |
| `crates/control-plane/src/management.rs` | `9fc3a987bd61749c249987b4304e6136247806e036d62d5451d105d6a2f796c2` |
| `crates/control-plane/src/pending_work.rs` | `8e15713b7b3ae22169b61c9b4587db3f529e729b3bfa5ad65e5015be8191ee94` |
| `crates/control-plane/src/queue.rs` | `30c7e568d936bd2869849266773aad3dbd8de44f7d1f4e925f74af31994f4d51` |
| `crates/control-plane/src/scheduler_engine.rs` | `7a1cf071a3809b32d5775d53dec72e2a320a16b1f76ee169860426f592a6add9` |
| `crates/control-plane/tests/m3_queue_metrics.rs` | `0681b56669dbc9dd2afa30052e8357f3d2bba183cbeb25c29b1da516815a76e8` |
| `crates/control-plane/tests/support/queue_metrics_review.rs` | `a8f0f49326d1bb8a144fe9c0741ab3488378ecee335c785af43f706d4f0919c0` |
| Oracle `results.tsv` | `ef1a29a7963da84458131fd1cc9b534956d2541ed383693fa2a3b5eb20a3f8c0` |
| Oracle `provenance.json` | `98d1dacb4d79bfe34c56a966752f08fbbd51fd0c184a5304bce8c5f229d05733` |

## Residual scope

Still open: aggregate queue counters (`queue-totals`), dispatch/outcome
counters, timers/histograms, switch meters, `sync_queue_*` metrics, HTTP
switching and the autoscaler/concurrency-control Task 6 surface. Completion
attribution metrics are not in this increment. Java `ADVANCED` native profile
and full Task 4 metric parity remain open; M3 is not closed. The root checker's
`queue-totals` branch was not claimed or implemented here.
