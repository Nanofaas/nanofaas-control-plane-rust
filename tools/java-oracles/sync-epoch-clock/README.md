# Wait-estimator epoch boundaries

Ten sequential observations from the **unchanged** pinned Java `WaitEstimator`
(commit `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`), with supplied logical
`Instant` values. No replacement production class, dependency, Spring context or
HTTP server. Executed locally with JDK 25; compilation uses 128 MiB and execution
32 MiB, both limited to two active processors. These are component observations,
not application footprint measurements.

The first two rows use the same elapsed time (30.1 seconds), but only the second
has crossed the epoch-aligned bucket boundary that excludes the original sample.
The next pair covers negative epoch times. The final six rows show that Java
clamps **epoch seconds before adding the fractional nanoseconds**, including the
negative threshold. Replacing this with a process-start clock or a clamp of the
combined nanoseconds changes behavior.

This supports preserving the original clock mapping in Rust; approved D19 changes
only bucket identity, not time origin. No Rust conformance claim is made here.
The zero-window tests are valid component inputs; Java duration configuration has
`@NotNull`, without a positive-duration constraint.

Reproduce from the Rust repository, with the pinned Java checkout and JDK path:

```bash
set -e
JDK=/home/michele/projects/.toolchains/temurin-25.0.5.1+2/jdk-25.0.5.1+2
probe_dir=$(mktemp -d /tmp/nanofaas-sync-epoch-XXXXXX)
"$JDK/bin/javac" -J-Xmx128m -J-XX:ActiveProcessorCount=2 -sourcepath '' \
  -d "$probe_dir/classes" \
  "$JAVA_REPO"/platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/admission/WaitEstimator.java \
  tools/java-oracles/sync-epoch-clock/SyncEpochClockProbe.java
"$JDK/bin/java" -Xmx32m -XX:ActiveProcessorCount=2 -cp "$probe_dir/classes" \
  SyncEpochClockProbe > "$probe_dir/results.tsv"
cmp tools/java-oracles/sync-epoch-clock/results.tsv "$probe_dir/results.tsv"
```
