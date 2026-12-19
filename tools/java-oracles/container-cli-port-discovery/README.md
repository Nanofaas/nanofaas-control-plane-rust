# CLI port discovery during container recovery

The pinned Java provider can remove a running replica after three unsuccessful
CLI port queries. The probe compiles the original CLI adapter and provider
and uses a fake command executor. It performs no real Docker operations.
[Java issue #312](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/312)

Run from the Rust repository with JDK 25 on PATH and `JAVA_REPO` pointing to the Java checkout.
Use the [same classpath as the namespace recovery probe](../container-delete-namespace/README.md).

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
  tools/java-oracles/container-cli-port-discovery/CliTransientDiscoveryProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.containerdeploymentprovider.CliTransientDiscoveryProbe
```

Observed on Linux x86_64 with Temurin 25.0.5.1:

```text
operations=[ps, port, port, port, rm, run, ps] originalReplicaAlive=false
```

The fake inventory starts with one running replica at the desired index.
The three port commands exit unsuccessfully. After the adapter reports no
endpoint, the provider removes the replica. The replacement run fails, and
its final cleanup discovery confirms the earlier deployment is gone.
