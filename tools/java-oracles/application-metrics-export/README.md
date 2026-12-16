# Original application metrics and profile exporter

This probe compiles 19 unchanged sources from baseline
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`, including `Metrics`,
`MetricsProfileConfiguration`, `SyncQueueMetrics`, their interfaces/model types
and the real `FunctionCapacityRegistry`. It uses 18 hash-checked binary JARs
(Micrometer 1.18.0, Prometheus 1.10.0, Spring 7.1.0 and their required types).
Two explicit no-op SLF4J stand-ins satisfy logging only; no production method
body or application class is replaced. Offload interfaces are compilation
prerequisites, not exercised behavior.

The driver calls the original metric methods with a real Prometheus registry.
It records 45 profile/phase observations (BASIC/ADVANCED/SOAK times 15 lifecycle
phases), represented by 3,508 selected TSV rows. It covers nine scalar counters,
three sync/async path counters, function timers and the original profile filter,
plus sync metric lifecycle with constant depth-reader constructor SPI fixtures.

Observed contracts include eager zero registration; counter names/types/labels;
repeated registration retaining values; removal and absent-name late events;
re-registration at zero; escaped labels; BASIC hiding named sync series while
preserving empty-tag global depth. Sync capacity updates preserve counters.
The profile-info gauge exports as `nanofaas_metrics_profile`. Timers export in
seconds: BASIC retains latency/e2e summaries, while detailed profiles expose
histograms. The recorded timer rows include count/sum/max and bucket-line counts,
**not bucket boundaries, bucket contents or percentile algorithm parity**.
The global sync capacity gauge belongs to another configuration class and is
not executed here.

Root independently replayed the probe byte-for-byte, then checked all nine
counter lifecycle/type expectations across the three profiles, equivalence of
recorded repeated-registration/removal rows and BASIC/detailed sync filtering.
The equivalence claim concerns selected recorded rows after dropping phase labels,
not unrecorded raw scrape contents. See `provenance.json` for source/JAR/driver/
results hashes and exact declared scope.

This is exporter/component evidence: it does **not** execute production
`AttemptCompletion`, admission/dispatch/retry event placement, scheduler switch
meters, concurrent lifecycle changes, Spring context or HTTP. Direct driver
increments cannot prove that the correct runtime event increments a counter.
It makes no Java/native footprint or full-server parity claim.

## Reproduction

Use JDK 25 and the existing dependency cache (no downloads). The output directory
must not exist; the runner verifies every hash, extracts pinned sources using
`git show`, compiles with `-sourcepath ''`, 128 MiB/two processors, runs with
32 MiB/two processors and compares recorded rows byte-for-byte.

```sh
python3 -I tools/java-oracles/application-metrics-export/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk25 \
  --dependency-cache .local/java-probes/queue-metrics-export \
  --output /tmp/nanofaas-application-metrics-replay
```
