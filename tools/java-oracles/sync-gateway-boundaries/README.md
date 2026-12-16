# Original Java sync-gateway boundary observations

22 local observations execute **35 unchanged original sources** at pinned Java
commit `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`: the sync gateway,
admission controller/estimator, engine/store/shared index, capacity registry and
supporting interfaces/value types. Two cached Spring 7.1.0 JARs supply the real
`ObjectProvider` interface. All source, dependency, driver and fixture hashes are
recorded and checked by the reproduction runner.

There are **five explicit replacement classes**, not hidden original-source claims:

- `InvocationTask`: immutable payload with name, id, attempt, queue size and lease;
  no execution record, canonical input retention or transport.
- `EngineInvocationEnqueuer`: enum-only compile fixture; none of the real
  enqueuer's admission/capability/retry methods execute.
- `QueueObservation`: no-op observation hook.
- `Logger` and `LoggerFactory`: no-op logging.

The driver implements `EngineDispatch` as a recording sink, releasing the actual
capacity lease on submit. It does not execute the real transport adapter, record
estimator submit samples, or map expiry to an execution record/HTTP response.
Admitted/rejected callbacks are counters in the driver, not Micrometer meters.
Engine readiness is supplied as true; the actual capacity registry acquires the
lease. All execution is sequential with a supplied clock.

Observed behavior:

- Zero/negative queue waits admit a pending ticket, which expires on the next
  engine pass without submission.
- Retry eligibility equal to its new deadline is refused as TIMEOUT; an earlier
  eligible retry waits and subsequently submits.
- Huge positive/negative durations throw arithmetic/date exceptions before
  admission and without a typed rejection callback. The probe does not execute
  `AttemptCompletion` or prove retry final settlement.
- Global/per-function depth limits reject; a manually claimed ticket is excluded
  from pending depth but still consumes the binding reservation cap. The driver
  moves that ticket through the real store directly in a single thread; this is
  not a concurrent engine claim test.
- Zero/negative estimated-wait thresholds reject an empty queue when filtering
  is enabled.
- A disabled gateway reports disabled, but direct calls to its admission method
  still admit and drain. This proves gateway behavior, not coordinator routing.
- Missing capacity generation rejects. A task constructed before removal and
  re-registration gets the **current** generation in its fresh scheduling ticket
  and dispatch lease. Logical execution-generation/retry behavior is outside
  this payload fixture and remains separately tested/inferred from source.

No full Spring context, configuration binding, HTTP server, SDK, execution record,
input-retention, actual enqueuer, transport or concurrent behavior is claimed.
The fixture selects the store cap itself; it does not execute
`SchedulerConfiguration` to prove composition rules. No Java files were edited.

Reproduce from the Rust checkout with the cached dependencies:

```bash
python3 tools/java-oracles/sync-gateway-boundaries/run.py \
  --java-repo "$JAVA_REPO" \
  --jdk /home/michele/projects/.toolchains/temurin-25.0.5.1+2/jdk-25.0.5.1+2 \
  --dependency-cache .local/java-probes \
  --output /tmp/nanofaas-sync-gateway-replay
```

The output directory must be empty. No downloads or Gradle build occur. Javac
uses a 128 MiB heap and Java a 32 MiB heap, both with two active processors;
these are probe limits, not application footprint measurements.
