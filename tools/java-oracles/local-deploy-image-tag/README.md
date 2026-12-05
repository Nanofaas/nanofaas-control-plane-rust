# Deploy of a locally built function with Podman

With `x-cli.build.push: false`, the CLI builds and tags an image in its
local runtime and submits the same tag to the control plane. The
Java `container-local` provider calls `pull` for that tag even when
its own Podman store has the image. A local `localhost/...` tag thus
fails when no registry is running. [Java issue #346](https://github.com/Nanofaas/nanofaas/issues/346)

The Java probe exercises the original `CliContainerRuntimeAdapter` at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with a disposable Podman 4.3.1
store. The CLI's `DeployCommand` forwards the tagged `FunctionSpec`
after the build. `DockerImageValidator` calls this adapter for
`DEPLOYMENT` specs. The probe verifies the last step with real Podman.

Use JDK 25 and the [pinned Java classpath](../container-delete-namespace/README.md).
From the Rust checkout with the Java checkout beside it, use a test
Podman installation without a registry on loopback. `PODMAN_ADAPTER`
is its absolute executable path. `LOCAL_TAG` must identify a function
image already built in that store and use the `localhost/` prefix.

```sh
set -eu
"$PODMAN_ADAPTER" image inspect "$LOCAL_TAG" >/dev/null
oracle_dir=$(mktemp -d)
trap 'rm -rf -- "$oracle_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C ../nanofaas archive "$base" \
  platform/libs/common/src/main/java \
  platform/libs/control-plane-spi/src/main/java \
  platform/libs/container-deployment-runtime/src/main/java \
  platform/modules/container-deployment-provider/src/main/java |
  tar -xf - -C "$oracle_dir"
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/local-deploy-image-tag/LocalDeployTagProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.containerdeploymentprovider.LocalDeployTagProbe \
  "$PODMAN_ADAPTER" "$LOCAL_TAG"
```

The Rust binary at `0b4e6ed` was also exercised with a Containerfile based
on `scratch` and the unchanged original Rust SDK workload. The Rust CLI
successfully built it with Podman, then registration failed after the
provider tried to pull the local tag. With the same artifact applied by
its full `sha256:` image ID through `fn apply`, the control plane reported
one ready replica, `invoke` returned output `31`, and `fn delete` removed
the replica. The report concerns a local shared runtime store. The Rust
CLI fix for direct deploy is tracked separately.
