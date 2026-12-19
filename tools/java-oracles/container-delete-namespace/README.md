# Container deletion after a namespace mismatch

The pinned Java provider rejects recovery when the saved prefix belongs to
another namespace. Its name-only teardown still lists the current namespace
and can remove a different deployment. The probe exercises the unmodified
provider with an in-memory adapter. It performs no real Docker operations.
[Java issue #311](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/311)

Run from the Rust repository with JDK 25 on PATH and `JAVA_REPO` pointing to the Java checkout.
Set `JAVA_ORACLE_CLASSPATH` to the absolute paths of these jars, separated by
colons:

- `slf4j-api-2.0.20.jar`
- `jackson-annotations-2.21.jar`, `jackson-core-3.1.8.jar` and `jackson-databind-3.1.8.jar`
- `spring-boot-4.2.0.jar` and `jakarta.validation-api-3.1.1.jar`

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
for module in platform/libs/common platform/libs/control-plane-spi \
  platform/libs/container-deployment-runtime platform/modules/container-deployment-provider
do
  git -C "$JAVA_REPO" archive "$java_base" "$module/src/main/java" | tar -xf - -C "$oracle_dir"
done
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/container-delete-namespace/ContainerNamespaceProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.containerdeploymentprovider.ContainerNamespaceProbe
```

Both runs on Linux x86_64 with Temurin 25.0.5.1 produced:

```text
reconcile rejected foreign persisted prefix
deprovision listed=[new/echo] removed=[new-nanofaas-echo-092c79e8f80e559e-r1]
```

The HTTP call path was traced in the pinned source. `FunctionService.remove`
hands the stored managed target to `ManagedDeploymentCoordinator.deprovision`,
which forwards its function name to the provider. The probe tests the
provider calls with that same argument and does not start the Java server.
