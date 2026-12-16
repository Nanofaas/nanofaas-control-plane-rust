# Sync queue properties: real Binder observations

The 41 rows execute Spring Boot 4.2.0 Binder against two unchanged production
records, `SyncQueueProperties` and `SyncQueueRuntimeDefaults`, from baseline
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. The driver supplies the eight values
from `application.yml` and overrides one field per observation. Seven cached
binary JAR hashes, source/driver/results hashes and scope are recorded in
`provenance.json`. There are no replacement production classes.

Observed binding rules:

- Both primitive boolean fields accept `true/FALSE`, `1/0`, `on/off`, `yes/no`.
  Empty, ASCII-space-only, unknown text and em-space-surrounded text fail binding.
  Do not reuse the async flag's custom `Boolean.parseBoolean` behavior here.
- Empty duration binds null; ASCII-space-only fails binding. Negative one ns
  and zero bind successfully for all three duration fields.
- Empty/space integer fails binding; zero and negative one bind successfully;
  signed hexadecimal `+0x10` binds as 16.

This probe deliberately does **not** install a Bean Validation handler or start a
Spring context. The source's `@NotNull` duration and `@Positive` integer constraints
apply later: the recorded null/zero/negative binding results are not claims of
successful application startup. Negative durations have no positivity annotation.
No gateway, HTTP or native implementation is exercised.

Reproduce using JDK 25 from the Rust repository root, with the seven cached JARs
listed below and a fresh temporary output directory:

```sh
set -e
probe_dir=$(mktemp -d /tmp/nanofaas-sync-binding-XXXXXX)
probe_cache=/path/to/cached-java-jars
probe_cp=
for artifact in spring-boot-4.2.0.jar spring-core-7.1.0.jar spring-beans-7.1.0.jar spring-context-7.1.0.jar spring-expression-7.1.0.jar commons-logging-1.3.5.jar jakarta.validation-api-3.1.1.jar; do
  probe_cp="${probe_cp:+$probe_cp:}$probe_cache/$artifact"
done
git -C "$JAVA_REPO" show 283e01a81fad40b05ff1f9a0b0586fcbf13e0205:platform/modules/sync-queue/src/main/java/it/unimib/datai/nanofaas/modules/syncqueue/config/SyncQueueProperties.java > "$probe_dir/SyncQueueProperties.java"
git -C "$JAVA_REPO" show 283e01a81fad40b05ff1f9a0b0586fcbf13e0205:platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/config/SyncQueueRuntimeDefaults.java > "$probe_dir/SyncQueueRuntimeDefaults.java"
mkdir "$probe_dir/classes"
javac -J-Xmx128m -J-XX:ActiveProcessorCount=2 -sourcepath '' -parameters \
  -cp "$probe_cp" -d "$probe_dir/classes" "$probe_dir/SyncQueueProperties.java" \
  "$probe_dir/SyncQueueRuntimeDefaults.java" tools/java-oracles/sync-properties-binding/SyncPropertiesBindingProbe.java
java -Xmx32m -XX:ActiveProcessorCount=2 -cp "$probe_cp:$probe_dir/classes" \
  SyncPropertiesBindingProbe > "$probe_dir/results.tsv"
cmp tools/java-oracles/sync-properties-binding/results.tsv "$probe_dir/results.tsv"
```

The second TSV column is the UTF-8 input encoded as hex, preserving empty and
whitespace values. Original sources are extracted into temporary storage and
are not vendored or modified.
