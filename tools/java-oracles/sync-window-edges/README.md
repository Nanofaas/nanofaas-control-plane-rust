# Signed and overflowing estimator windows

These 12 sequential observations execute one unchanged `WaitEstimator` class from
Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. They supplement the
[22 ordinary estimator observations](../sync-wait-estimator/README.md).
There are no stand-ins or external dependencies, and no Spring configuration,
gateway, HTTP, concurrency or native parity claim.

A representable negative nanosecond duration produces a zero-length window:
the sample is visible at its timestamp and absent one nanosecond later. A negative
duration whose conversion to nanoseconds overflows instead reaches Java's overflow
fallback and keeps the sample at all three tested offsets. A positive overflowing
duration also keeps the sample, but uses the original seconds as the throughput
divisor. Preserving these rules avoids silently introducing new startup validation
or changing signed-duration normalization in the port.

Reproduce from the Rust repository root with JDK 25:

```sh
set -e
probe_dir=$(mktemp -d /tmp/nanofaas-sync-window-XXXXXX)
source_path=platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/admission/WaitEstimator.java
git -C "$JAVA_REPO" show "283e01a81fad40b05ff1f9a0b0586fcbf13e0205:$source_path" > "$probe_dir/WaitEstimator.java"
mkdir "$probe_dir/classes"
javac -J-Xmx128m -J-XX:ActiveProcessorCount=2 -sourcepath '' \
  -d "$probe_dir/classes" "$probe_dir/WaitEstimator.java" \
  tools/java-oracles/sync-window-edges/SyncWindowEdgesProbe.java
java -Xmx32m -XX:ActiveProcessorCount=2 -cp "$probe_dir/classes" \
  SyncWindowEdgesProbe > "$probe_dir/results.tsv"
cmp tools/java-oracles/sync-window-edges/results.tsv "$probe_dir/results.tsv"
```

Source, driver and result hashes are recorded in `provenance.json`. Original Java
sources are extracted into the temporary directory and are not vendored or edited.
