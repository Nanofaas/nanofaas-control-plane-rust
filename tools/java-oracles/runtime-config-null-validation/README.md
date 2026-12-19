# Runtime-config null values

The probe builds the original Java service and both namespace extensions.
It supplies in-memory scheduler and admission-limit controls and decodes
the input with Jackson. The namespace validators report their ordinary type
errors for JSON null. The service fails before calling them because it copies
the patch with `Map.copyOf`. The controller maps namespace validation to HTTP
422. The fixture runs the service directly and does not start Spring.
[Java issue #318](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/318)

Run from the Rust repository with JDK 25 and the Java checkout beside it.
Set `JAVA_ORACLE_CLASSPATH` to Jackson annotations 2.21, Jackson core and
databind 3.1.8, and Micrometer core, commons and observation 1.18.0.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "$JAVA_REPO" archive "$java_base" \
  platform/libs/control-plane-spi/src/main/java \
  platform/modules/runtime-config/src/main/java \
  | tar -xf - -C "$oracle_dir"
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/runtime-config-null-validation/RuntimeConfigNullProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.runtimeconfig.RuntimeConfigNullProbe
```

Observed on Linux x86_64 with Temurin 25.0.5.1.

```text
scheduler validate=NullPointerException update=NullPointerException revision=0
control-plane validate=NullPointerException update=NullPointerException revision=0
validSchedulerPatch=committed revision=1
```
