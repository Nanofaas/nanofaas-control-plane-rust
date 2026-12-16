# Original retry observer boundaries

Fourteen deterministic observations execute unchanged original `AttemptCompletion`,
`AttemptNotifications`, record, input and capacity code from baseline
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. The 35-source/five-stand-in compilation
scope follows the [publication-overflow probe](../retry-publication-overflow/README.md):
model inputs, a minimal settlement store and no-op SLF4J are explicit fixtures.
The driver adds a recording observer and controlled retry scheduler; there are
no JARs, Spring context, actual gateway, engine or HTTP requests.

| Scenario | Actual notifications / result |
| --- | --- |
| Accepted retry | `retried` precedes scheduler publication; record remains queued on attempt 2 |
| False publication | `retried`, publication, one completed error with both timing markers `NO_ATTEMPT` |
| Throwing publication | Same observer sequence and prior-error settlement as false publication |
| Remove/re-register before completion | Scheduler is called, but retry/completed observations are generation-fenced |
| Input retain fails before publication | No retry/publication/completed observation; original Java throws and leaves queued attempt 2 (known issue #293, approved native D18 correction) |
| Retry observer throws | Notification failure is swallowed; publication and later callback completion proceed |

For both accepted-publication cases, a callback before the next dispatch emits
one warm completion with both timing markers `NOT_MEASURABLE`; an identical later
callback emits no second completion. This pins source semantics for future
outcome counters without claiming that a physical attempt was dispatched.

The fixture store performs real record settlement but does **not** wire the
store's terminal observer. Missing `terminal` events in these rows are therefore
not evidence that the actual application omits them. `ExecutionCompletionHandler`,
`Metrics` and its metered retry wrapper are not executed: notification order
is proved here; the mapping to concrete metric calls remains a separately
reviewed original-source relationship. Generic queue rejection counters cannot
be inferred solely from this probe's false/throw sequence.

A held real physical-input owner overlaps completion. Fixture-only cleanup after
the observations releases any accepted queued owner and closes the physical
owner; all six scenarios finish with zero logical/input reservations. This is
not a live HTTP drain or a test of original store/cache/idempotency behavior.

`provenance.json` hashes every original source, fixture, driver and result.
Reproduce with JDK 25; compiler/runtime are limited to 128/32 MiB and two CPUs:

```sh
python3 tools/java-oracles/retry-observer-boundaries/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk25 \
  --output /tmp/nanofaas-retry-observer-replay
```
