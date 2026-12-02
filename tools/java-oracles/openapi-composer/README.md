# Original OpenAPI composer observations

Nine local observations against `Nanofaas/nanofaas-gradle-plugin` tag `v0.1.3`, the version pinned by the NanoFaaS Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. This is the actual unchanged composer with its declared SnakeYAML 2.7 dependency, without stand-ins. It is not a full Gradle build or server integration test.

`provenance.json` records original source URL/blob/SHA-256, dependency URL/hash, driver, all input fixtures and observed TSV hashes. `OpenApiComposer.java` and the binary dependency are intentionally not vendored here. Obtain the exact files from those URLs and verify their hashes before compiling.

To reproduce, copy this directory and the verified original `OpenApiComposer.java` into a temporary working directory. Use JDK 25 and the verified binary SnakeYAML JAR (avoid source JARs on the classpath). Replace the illustrative paths below with those actual files:

```sh
javac -J-Xmx128m -J-XX:ActiveProcessorCount=2 -sourcepath '' \
  -cp /path/to/snakeyaml-2.7.jar -d /tmp/composer-probe/classes \
  /tmp/composer-probe/OpenApiComposer.java /tmp/composer-probe/OpenApiProbe.java
java -Xmx32m -XX:ActiveProcessorCount=2 \
  -cp /path/to/snakeyaml-2.7.jar:/tmp/composer-probe/classes \
  it.unimib.datai.nanofaas.gradle.OpenApiProbe /tmp/composer-probe \
  > /tmp/composer-probe/actual.tsv
diff -u tools/java-oracles/openapi-composer/results.tsv /tmp/composer-probe/actual.tsv
```

The driver writes composed `out.yaml` into the temporary fixture directories. Do not execute it against the versioned fixtures directly.

Cases cover async response replacement, identical/conflicting leaf patches, unknown operation targets, duplicate methods, adding a method on an existing path, forbidden fragment roots, duplicate operation IDs, and parent removal followed by a child patch. The last observation documents the original composer's leaf-only conflict detection, explicitly acknowledged in its source; it is not evidence that every potentially overlapping subtree patch is rejected. This finite set is not exhaustive OpenAPI validation.
