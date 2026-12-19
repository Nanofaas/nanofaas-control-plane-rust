# Physical replica drain deadline

The original Java `ManagedReplicaPool` can exceed the remaining time for a
drain or quiesce operation. A matching receipt arriving after the deadline can
make the operation report success. The local provider passes a remaining
teardown budget to this pool. [Java issue #313](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/313)

Run with JDK 25 from the Rust repository, with the Java checkout beside it.
The probe builds the original Java pool and SPI without third-party jars.
One occupied replica uses a fake receipt probe with a 150 ms bounded response.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
for module in platform/libs/control-plane-spi platform/libs/container-deployment-runtime; do
  git -C "$JAVA_REPO" archive "$java_base" "$module/src/main/java" | tar -xf - -C "$oracle_dir"
done
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/container-drain-deadline/DrainDeadlineProbe.java
java -cp "$oracle_dir/classes" it.unimib.datai.nanofaas.containerdeployment.DrainDeadlineProbe
```

Both runs on Linux x86_64 with Temurin 25.0.5.1 produced these results.

```text
drain budget=20ms elapsed=151ms success=true
quiesce budget=20ms elapsed=151ms success=true
```
