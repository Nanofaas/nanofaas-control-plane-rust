# Kubernetes image inventory entry cap

The original inventory is used by the P2P node information collector when
image sharing is enabled. It reads `Node.status.images`, which is a kubelet
cache observation with unknown freshness. [Java issue #320](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/320)

The probe runs the unchanged Java source at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with Fabric8 8.0.0 on loopback.
Each scenario returns a NodeList with one node and sets the entry cap to
one. The middle case has the same useful entries as the first case.

```text
one-named PARTIAL SOURCE_AGE_UNKNOWN 1
named-then-unnamed UNAVAILABLE LIMIT_EXCEEDED 0
two-named UNAVAILABLE LIMIT_EXCEEDED 0
```

Set `JAVA_ORACLE_CLASSPATH` to the JARs listed in the
[Fabric8 probe provenance](../k8s-auth-refresh/provenance.json).
Run from the Rust checkout with JDK 25 and the Java checkout beside it.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "$JAVA_REPO" archive "$java_base" \
  platform/libs/control-plane-spi/src/main/java \
  platform/modules/k8s-deployment-provider/src/main/java \
  | tar -xf - -C "$oracle_dir"
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/k8s-image-inventory-limit/ImageInventoryLimitProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.k8s.ImageInventoryLimitProbe
```

The Rust operation skips unnamed records before counting, preserves the
order of distinct names, and requests one page of up to 100 nodes at a
time. It retains at most the caller’s entry limit and applies the timeout
to the entire fetch. An error on any page discards the snapshot. The
source is currently compiled only for tests. The P2P collector still
needs to enforce its independent payload size limit before sharing.

```sh
cargo test --locked --no-default-features -p nanofaas-control-plane \
  --lib kubernetes_image_inventory_tests
```
