# Podman immutable image IDs in the Java CLI adapter

The pinned Java adapter rejects an immutable local image even when a real
Podman inspect succeeds and returns the same full digest. Podman returns
the hexadecimal ID without the `sha256:` prefix. Rust accepts either
spelling after an exact digest comparison. [Java issue #339](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/339)

Run with JDK 25 from the Rust repository, with the Java checkout beside it.
Use the [Java oracle classpath](../container-delete-namespace/README.md).
`PODMAN_ADAPTER` is the absolute path of the executable for a test Podman
installation. Set `LOCAL_IMAGE` to an already imported immutable image ID
with its `sha256:` prefix. The probe only runs image inspection.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "$JAVA_REPO" archive "$base" \
  platform/libs/common/src/main/java \
  platform/libs/control-plane-spi/src/main/java \
  platform/libs/container-deployment-runtime/src/main/java \
  platform/modules/container-deployment-provider/src/main/java \
  | tar -xf - -C "$oracle_dir"
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/podman-image-id/PodmanImageIdProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.containerdeploymentprovider.PodmanImageIdProbe \
  "$PODMAN_ADAPTER" "$LOCAL_IMAGE"
```

With Podman 4.3.1 the inspect command exited 0, all 64 hexadecimal digits
matched, and the original adapter rejected the image. The Rust regression
also checks that a different digest or truncated ID is rejected.
