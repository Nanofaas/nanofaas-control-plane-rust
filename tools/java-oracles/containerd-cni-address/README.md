# CNI address selection in the Java containerd provider

The [shared CNI result](../../../tests/fixtures/local-provider/containerd-cni-address.json)
assigns the first IP to a host interface and the second to the replica's
`eth0`. The unmodified Java CNI converter drops the interface association.
The original NanoFaaS adapter selects the first IP as the endpoint.
The Rust regression checks selection by interface and sandbox using the same JSON.
[Java issue #338](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/338) ·
[CNI result format](https://github.com/containernetworking/cni/blob/spec-v1.1.0/SPEC.md#result)

Use JDK 25 and the same `JAVA_ORACLE_CLASSPATH` as the
[containerd namespace recovery probe](../containerd-namespace-recovery/README.md),
adding `com.google.code.gson:gson:2.11.0`, the runtime dependency pinned by
`libcni-java:0.24.0`. Run from the Rust repository, with the Java checkout beside it.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "$JAVA_REPO" archive "$base" \
  platform/libs/common/src/main/java \
  platform/libs/control-plane-spi/src/main/java \
  platform/libs/container-deployment-runtime/src/main/java \
  platform/modules/containerd-deployment-provider/src/main/java \
  | tar -xf - -C "$oracle_dir"
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/containerd-cni-address/ContainerdCniAddressProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.containerddeploymentprovider.ContainerdCniAddressProbe \
  tests/fixtures/local-provider/containerd-cni-address.json
```

The probe enters the original CNI result converter and endpoint selector
with a synthetic ADD result. It does not execute plugins or send traffic.

```text
attachment=[192.0.2.1/24, 198.51.100.2/24] endpoint=http://192.0.2.1:8080 expected=http://198.51.100.2:8080
```
