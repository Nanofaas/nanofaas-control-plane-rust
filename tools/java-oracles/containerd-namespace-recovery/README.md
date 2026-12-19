# Containerd recovery across namespaces

The probe compiles the original NanoFaaS `ContainerdDeploymentProvider` and
`ContainerdRuntimeAdapter`. It supplies two independent inventories through
the original containerd client interfaces. Both have an `echo` replica with the
same generated ID and labels. They have different CNI IPs. The second provider
adopts the replica in the other namespace using the first provider's saved
deployment objects. Deprovision removes that replica and leaves the original
one present. The test only uses local in-memory inventories.
[Java issue #317](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/317)

Run with JDK 25 from the Rust repository, with the Java checkout beside it.
Set `JAVA_ORACLE_CLASSPATH` as in the
[namespace recovery probe](../container-delete-namespace/README.md), adding the
three artifacts from Maven Central pinned by `deploy/containerd-rootless/dependencies.env`.

| Artifact | SHA-256 |
| --- | --- |
| `io.github.nanofaas:containerd-java:0.25.0` | `67b69020090cfee78b7cee4bdb4659ee92f0ce6db9e7557e1bfc2a6d090a70e4` |
| `io.github.nanofaas:containerd-java-cni:0.25.0` | `9427d7035ecf2af0d6342fe75d5cd4ea9fa74e567a0c286ca7035793490c7ca2` |
| `io.github.nanofaas:libcni-java:0.24.0` | `605920ea23c3e3d1aa079ee481f14bfe3eda4243a849e8200f258d1384edd879` |

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "$JAVA_REPO" archive "$java_base" \
  platform/libs/common/src/main/java \
  platform/libs/control-plane-spi/src/main/java \
  platform/libs/container-deployment-runtime/src/main/java \
  platform/modules/containerd-deployment-provider/src/main/java \
  | tar -xf - -C "$oracle_dir"
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/containerd-namespace-recovery/ContainerdNamespaceProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.containerddeploymentprovider.ContainerdNamespaceProbe
```

Observed on Linux x86_64 with Temurin 25.0.5.1.

```text
savedNamespace=original adoptedNamespace=other removed=[nanofaas-echo-092c79e8f8-r1] originalStillPresent=true
```
