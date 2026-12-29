# Named USER in the Java containerd adapter

The NanoFaaS baseline `8a681ff4a83badd28f8350f68f227737e8cb5ce8` pins
`containerd-java:0.25.0`. The probe calls the original OCI spec builder
with two synthetic image configs. It inspects the generated process user
without starting a daemon or a container.
[Java issue #337](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/337) ·
[OCI image configuration](https://github.com/opencontainers/image-spec/blob/v1.1.1/config.md#properties)

Use JDK 25 and the same `ORACLE_JARS` as the
[OCI media type oracle](../containerd-oci-media-type/README.md), adding
`org.slf4j:slf4j-api:2.0.17`. Run from the repository root.

```sh
set -eu
classes=$(mktemp -d)
trap 'rm -rf "$classes"' EXIT
javac -cp "$ORACLE_JARS/*" -d "$classes" \
  tools/java-oracles/containerd-oci-user/OciUserProbe.java
java -cp "$classes:$ORACLE_JARS/*" io.nanofaas.containerd.internal.OciUserProbe
```

```text
Image config.User=1000:1001 -> OCI process.user=1000:1001
Image config.User=app -> OCI process.user=0:0
```

The [Rust runtime probe](../../../platform/libs/containerd/README.md#prova-locale-del-task-con-crun)
uses the selected snapshot's synthetic account files and asserts the UID,
primary GID and supplementary group observed inside a real crun task.
