# Retry publication overflow settlement

Eight local observations execute **35 unchanged original Java sources** at
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`, including `AttemptCompletion`,
`ExecutionRecord`, input ownership, capacity and retry support. No dependency
JAR is needed. Sources, driver, results and the five explicit stand-ins are
hashed in `provenance.json`.

The `RetryScheduler` driver triggers real JDK `Instant.plus(Duration)` arithmetic
and date-range exceptions, using the same two huge durations observed by the
separate original gateway probe. **This probe does not run the gateway or engine**:
it verifies what the original completion code does when retry publication throws.
The two probes support separate parts of the path, not an end-to-end execution.

Both exceptions produce the same original completion behavior:

- Retry attempt advances to 2, then settles ERROR with the original error code,
  HTTP status 503 and response header.
- Cold-start metadata resets to false/null.
- Logical ownership is released immediately. The physical input opened before
  the callback remains charged until the driver closes it, then input ownership
  reaches zero. No real network transport is involved.

The five replacement classes are the same narrowly scoped fixtures used for the
previous input-ownership diagnostic: no-op `Logger`/`LoggerFactory`, a
`FunctionSpec` carrying retry count, an `InvocationRequest` carrier, and a
completion-facing `ExecutionStore`. That store uses a map and invokes the real
record's `beginSettlement`/`publishTerminal`; it does not implement Caffeine,
retention, administrative expiry, idempotency or full archiving. The driver also
provides a no-op `AttemptObserver`.

This confirms the source review correction: retry publication overflow is caught
and concludes with the prior answer. It is not evidence of a stuck Java retry,
a whole HTTP/Spring context test, full store behavior, concurrent correctness or
an application memory measurement. SDK and Java files remain unchanged.

Reproduce from the Rust checkout:

```bash
python3 tools/java-oracles/retry-publication-overflow/run.py \
  --java-repo "$JAVA_REPO" \
  --jdk /home/michele/projects/.toolchains/temurin-25.0.5.1+2/jdk-25.0.5.1+2 \
  --output /tmp/nanofaas-retry-overflow-replay
```

The output directory must be empty. Compilation uses 128 MiB, execution 32 MiB,
both with two active processors. No network download or Gradle build occurs.
