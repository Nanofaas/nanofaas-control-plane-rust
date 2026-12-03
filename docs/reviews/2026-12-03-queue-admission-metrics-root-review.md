# Queue admission metrics: independent acceptance

Accepted on 2026-12-03 after reviewing DeepSeek's xhigh implementation and
running local checks independently. This delivers the per-function workload
gauges, six sync/async admission counters and active-scheduler gauge. Full
Task 4 observability and M3 remain open.

## Architecture and compatibility

Six fixed counters live in the existing capacity generation, under its existing
mutex. Events are name-scoped at Java admission/replay call sites; they do not
claim completion attribution to an older generation. Retire/install and physical
lease release preserve replacement state. No extra historical-name map,
lifecycle callback, task, dependency or quota was introduced.

Management clones maintained reservation counts once and snapshots current
capacity once, then formats with both locks released. Gauge names are active
registered names plus names with engine reservations. Physical HTTP ownership
alone does not retain a deleted function's series. This is a set of bounded
observations, not an atomic global snapshot or lock-free implementation.

The actual Java exporter oracle establishes names/filtering/escaping, including
`function_inFlight`. Admission ordering was reviewed against the Java sources:
queued publication counts before coordinator attachment; direct admission counts
before physical capacity acquisition; replay counts before waiter reservation.
Generic quota failures do not become queue refusals. BASIC omits effective
concurrency, while SOAK exposes it.

## Corrections made in review

- The concurrent HTTP test discarded `JoinError` values, hiding possible inner
  assertion failures. Every joined task now must finish without panicking.
- A capacity comment incorrectly implied generation fencing of name-scoped metric
  events. The comment now describes the actual contract.
- The once-only replay unit test exercises its helper twice; it does not force a
  real lookup/subscription race. Its name/comment and this report make that scope
  explicit. Real HTTP replay under waiter saturation and settled replay are
  independently covered.
- Removed redundant sorting of names already collected from a `BTreeMap`.
- An implementer composed-suite run timed out waiting for a restarted process.
  The isolated test and later full runs passed, but the cause is unconfirmed.
  The process harness now reports child exit status, stdout and stderr on failed
  readiness, preserving its timeout and existing assertions. No server behavior
  was changed or unsupported root cause asserted.

## Independent evidence

[Machine-readable results](../testing/m3-queue-admission-metrics-verification.json)
record the frozen artifact and source-manifest hashes. Sources were identical
before and after the checks.

- Core workspace: 779 passed, zero failed, three pre-existing ignored.
- Async: 736 passed, zero failed, one pre-existing ignored.
- Async plus build-metadata: 744 passed, zero failed, one pre-existing ignored.
- Clippy with warnings denied for all three configurations; formatting passed.
- Seven independent process cases from `scripts/check_queue_metrics_local.py`:
  BASIC/SOAK workload observations, concurrency PATCH, delete/re-register while old
  HTTP calls drain, replacement counters surviving that drain, async admission/
  full/refusal/replay, sync replay before waiter refusal, DIRECT physical-capacity
  refusal accounting, and input-reader caps one/two.
- Eleven existing async ownership/retry/callback/idempotency process cases passed.
- Three real Rust SDK cases and three real Python SDK cases passed. Python cases
  include retry, callback and keyed replay without another physical dispatch.
- All 262 SDK files unchanged; inventory checked 40 contracts, 15 M2 scenarios
  and 72 configuration keys.

The initial independent RED observations on release `ce33c35` were missing
`function_queue_depth` and missing initial path-counter series. Later process
branches were first exercised after implementation; no broader RED coverage is
claimed. Component coverage includes claimed/submitting reservation counts,
failed catalog saves and caller cancellation with an owned transaction. No
controlled full HTTP subscription race or Java whole-server parity is claimed.

Reproduce the process checks from the repository root, after building with
`--features async-queue`, using:

```sh
python3 scripts/check_queue_metrics_local.py --binary target/debug/nanofaas-control-plane
```

This acceptance does not measure a new release footprint. Aggregate enqueue/
rejection/dispatch/outcome counters, timers/histograms, ADVANCED profile,
sync-queue and the remaining modules remain explicit work.
