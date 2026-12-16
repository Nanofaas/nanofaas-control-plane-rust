# Sync wait estimator component oracle

The 22 observations in `results.tsv` execute one unchanged `WaitEstimator`
production class from the pinned Java commit. There are no stand-ins, dependency
JARs, Spring context or HTTP server. They prepare queue-plan Task 5; no Rust
implementation or concurrency equivalence is claimed.

Cases cover empty samples, nonpositive depth, per-function threshold/global
fallback, a full state table, explicit removal, exact/straddling window boundaries,
clock rollback, idle maintenance/eviction, subsecond and zero windows, and invalid
state capacity. The configured window's throughput divisor is at least one whole
second. The straddling case demonstrates that falling below the function's lower
sample threshold can select the global estimate.

Use JDK 25 and the sibling Java repository. From the Rust repository root:

```sh
set -e
probe_dir=$(mktemp -d /tmp/nanofaas-wait-estimator-XXXXXX)
source_path=platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/admission/WaitEstimator.java
git -C "$JAVA_REPO" show "283e01a81fad40b05ff1f9a0b0586fcbf13e0205:$source_path" > "$probe_dir/WaitEstimator.java"
mkdir "$probe_dir/classes"
javac -J-Xmx128m -J-XX:ActiveProcessorCount=2 -sourcepath '' \
  -d "$probe_dir/classes" "$probe_dir/WaitEstimator.java" \
  tools/java-oracles/sync-wait-estimator/WaitEstimatorRootProbe.java
java -Xmx32m -XX:ActiveProcessorCount=2 -cp "$probe_dir/classes" \
  WaitEstimatorRootProbe > "$probe_dir/results.tsv"
cmp tools/java-oracles/sync-wait-estimator/results.tsv "$probe_dir/results.tsv"
```

Source, driver and result hashes are in `provenance.json`. Original Java sources
are extracted into the temporary directory and are not vendored or modified.
