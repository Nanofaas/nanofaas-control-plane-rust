# Original timer distribution semantics

Pinned Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
One unchanged `MetricsProfileConfiguration` class, 18 hash-checked cached actual
JARs (Micrometer 1.18.0 / Prometheus 1.10.0 and dependencies), no application
stand-ins. Drivers create a latency timer directly with the original profile
filter; they do not execute the original Metrics facade, invocation runtime,
Spring application, HTTP, concurrent recording or lifecycle registration.

`results.tsv`: 33 profile/phase observations, 1,683 selected timer/type lines.
BASIC summary; ADVANCED/SOAK histograms with 69 bucket labels. Negative duration
is ignored; zero counts. Seven samples (0ns, 1ns, 999999ns, 1ms, 2ms, 60s, 61s)
produce count 7, sum 121.004 seconds and maximum 61 seconds. Count/sum/buckets
remain cumulative when the maximum expires at 180 seconds in this clock setup.
The exact finite bucket labels/counts are included, unlike the earlier exporter
probe's bucket-line counts. A later 2ms sample updates count/sum/max.

`max-window.tsv`: 13 rows over two steered-clock runs. A 61s sample at clock zero
and a 2ms sample at wall time 100s yield max 61s through 179999ms, 2ms at 180000ms
through 239999ms, and zero at 240000ms. The second sample therefore does not have
its own 180-second TTL. A wall-clock rollback to 40s after recording at 100s,
while monotonic time stays nondecreasing, preserves these wall-clock boundaries.
This supports bounded rotating-window semantics, not an individual-sample list.

These are finite examples for one timer family with default registry settings.
They do not prove all clock jumps, overflow, custom distribution configuration,
all timer families, event placement, or equivalence of a future Rust implementation.
The driver clocks are explicit fixtures. Initial exploratory compilation used
try-with-resources, which the registry does not implement; this fixture error was
fixed to explicit close before obtaining the recorded results.

Replay with a new output directory and the previously cached dependencies:

```sh
python3 -I tools/java-oracles/timer-distribution-semantics/run.py \
  --java-repo "$JAVA_REPO" \
  --jdk /home/michele/projects/.toolchains/temurin-25.0.5.1+2/jdk-25.0.5.1+2 \
  --dependency-cache .local/java-probes/queue-metrics-export \
  --output /tmp/nanofaas-timer-distribution-replay
```

The runner verifies source, driver, dependency and expected-result hashes,
extracts the original source again, compiles with an empty sourcepath, and
requires byte-identical results from fresh classes. It does not download files.

## Sum overflow probe

`overflow.tsv` adds four lines from a SOAK init timer with the same original
profile filter. Recording Long.MAX_VALUE milliseconds then 1 millisecond yields
count2 and negative sumSeconds -9.223372036853775E9; scrape still succeeds. The
first value is saturated by TimeUnit conversion to Long.MAX_VALUE nanoseconds;
Micrometer PrometheusTimer then accumulates nanoseconds in a signed LongAdder
that wraps on the second sample. The original ExternalDispatcher parses the
header as Long and ExecutionCompletionHandler forwards non-null init values to
Timer.record(..., MILLISECONDS). Those application callsites were reviewed,
not executed by this driver: no full external HTTP dispatch claim.

## Independent construction-phase boundary probe

`ConstructionPhaseProbe.java` adds 36 observations across BASIC, ADVANCED and SOAK, using the same actual dependencies and unchanged profile configuration. Wall time starts at 7 seconds, independent of the monotonic clock. The initial maximum expires at wall 187 seconds; the 2 ms sample recorded at wall 107 seconds expires at 247 seconds. After a jump to 600 seconds and a rollback to 599 seconds, a new 3 ms maximum survives through 726999 ms and expires at 727000 ms: the construction phase remains aligned. Counts and sums do not expire. This finite primitive probe does not test application event placement or runtime scheduling.

## Histogram snapshot isolation and converter boundary

`HistogramSnapshotProbe.java` adds five observations using the actual Micrometer/Prometheus dependencies. A captured histogram snapshot remains unchanged after a later 1 ms record; a fresh snapshot sees the sample. A separate reflection fixture passes a deliberately skewed count/bucket pair (total 0, finite bucket 1) to the actual private collector conversion: its negative residual is clamped to zero, leaving cumulative `+Inf` at 1. This verifies detached snapshots and the converter boundary, not the occurrence of a concurrent Java HTTP race or a Java bug. The deprecated `CountAtBucket` constructor warning is expected for this fixture.
