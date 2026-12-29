# OCI manifest media type in the Java containerd adapter

The NanoFaaS baseline `8a681ff4a83badd28f8350f68f227737e8cb5ce8` pins
`containerd-java:0.25.0`. The probe calls the original
`ImageRootfsResolver` from that JAR against loopback gRPC. Both image
targets have the same valid descriptor media type. Only the presence of
the corresponding field in the manifest JSON differs.
[Java issue #336](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/336) ·
[OCI Image Manifest property descriptions](https://github.com/opencontainers/image-spec/blob/v1.1.1/manifest.md#image-manifest-property-descriptions)

Set `ORACLE_JARS` to a directory containing these Maven Central artifacts.
The first JAR is also pinned by the
[namespace probe](../containerd-namespace-recovery/README.md).

- `io.github.nanofaas:containerd-java:0.25.0`
- `io.grpc` version `1.73.0` for `grpc-netty-shaded`, `grpc-core`,
  `grpc-api`, `grpc-context`, `grpc-util`, `grpc-stub`, `grpc-protobuf`
  and `grpc-protobuf-lite`
- `com.google.protobuf` version `4.35.0` for `protobuf-java` and `protobuf-java-util`
- `com.google.guava:guava:33.4.8-jre` and `com.google.guava:failureaccess:1.0.3`
- `com.google.code.gson:gson:2.13.1` and `io.perfmark:perfmark-api:0.27.0`

Run from the root of this repository with JDK 25.

```sh
set -eu
classes=$(mktemp -d)
trap 'rm -rf "$classes"' EXIT
javac -cp "$ORACLE_JARS/*" -d "$classes" \
  tools/java-oracles/containerd-oci-media-type/OciMediaTypeProbe.java
java --enable-native-access=ALL-UNNAMED -cp "$classes:$ORACLE_JARS/*" \
  io.nanofaas.containerd.internal.OciMediaTypeProbe
```

```text
descriptor and body mediaType: chainId=sha256:1111111111111111111111111111111111111111111111111111111111111111
descriptor mediaType only: unsupported manifest media type:
```

The [native containerd test](../../../platform/libs/containerd/README.md#prova-locale-con-un-daemon)
uses a multiarch index whose child manifests omit the body field.
