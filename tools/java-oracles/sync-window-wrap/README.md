# Wait estimator bucket wrap diagnostic

This diagnostic reproduces [Java issue #294](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/294)
using one unchanged pinned `WaitEstimator` source, no stand-ins or external JARs.
The source blob `66634c51b083af9ba294f3faad216f3a09d5e59d` also matched `main`
when checked on 2026-12-03. The driver supplies logical instants; it does not wait
133 seconds or use threads.

The 30 ns positive window makes the packed bucket tag wrap observable quickly.
The recorded final two Java values (`1.0`, `Infinity`) are **bug diagnostics**,
not desired Rust compatibility expectations. An expired sample should not return
a finite estimate, and a fresh sample should not be lost from global fallback.
See the [proposed port decision](../../../docs/reviews/2026-12-03-estimator-bucket-identity.md).

Reproduce from the Rust repository root using JDK 25:

```sh
set -e
probe_dir=$(mktemp -d /tmp/nanofaas-sync-wrap-XXXXXX)
source_path=platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/admission/WaitEstimator.java
git -C "$JAVA_REPO" show "283e01a81fad40b05ff1f9a0b0586fcbf13e0205:$source_path" > "$probe_dir/WaitEstimator.java"
mkdir "$probe_dir/classes"
javac -J-Xmx128m -J-XX:ActiveProcessorCount=2 -sourcepath '' \
  -d "$probe_dir/classes" "$probe_dir/WaitEstimator.java" \
  tools/java-oracles/sync-window-wrap/SyncWindowWrapProbe.java
java -Xmx32m -XX:ActiveProcessorCount=2 -cp "$probe_dir/classes" \
  SyncWindowWrapProbe > "$probe_dir/results.tsv"
cmp tools/java-oracles/sync-window-wrap/results.tsv "$probe_dir/results.tsv"
```

This is sequential component evidence. No default-window failure, full Spring
binding, HTTP rejection, concurrent failure or Gradle/JUnit run is claimed.
Source/driver/result hashes and execution limits are in `provenance.json`.
