# Deploy of a locally built function with Podman

With `x-cli.build.push: false`, the CLI builds and tags an image in its
local runtime and submits the same tag to the control plane. The
Java `container-local` provider calls `pull` for that tag even when
its own Podman store has the image. A local `localhost/...` tag thus
fails when no registry is running. [Java issue #346](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/346)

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
git -C "$JAVA_REPO" archive "$base" \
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

## Accettazione end-to-end Rust

La modalità di deploy riusa la fixture Podman esistente. Servono un
adattatore Podman per uno store di prova isolato, `curl`, `ldd`, `awk`,
Python 3 e l’eseguibile della funzione SDK originale della
[prova one-shot](../../../docs/testing/m4-docker-release-preview.md).
`PODMAN_ADAPTER` deve preservare lo stesso store per build e avvio.

```sh
cargo build --locked --offline --no-default-features \
  --features nanofaas-control-plane/container-deployment-provider \
  -p nanofaas-control-plane -p nanofaas-cli
NANOFAAS_NATIVE_ONE_SHOT_BINARY="$workload" \
NANOFAAS_NATIVE_DEPLOY_CLI="$PWD/target/debug/nanofaas" \
  sh scripts/test-docker-native.sh - "$PWD/target/debug/nanofaas-control-plane" "$PODMAN_ADAPTER"
```

La fixture verifica la corrispondenza tra l’ID completo dell’immagine e
quello salvato nel catalogo, poi controlla che una replica sia pronta,
che l’SDK risponda con `31` e che la CLI rimuova la replica. Sul binario di
`0b4e6ed` il comando rifiuta `--local-image`; la variante preesistente
passa registrazione, invocazioni, recupero e rimozione con Podman 4.3.1.
Una prova separata sullo stesso runtime ha confermato che `podman build
--iidfile` e `podman image inspect` restituiscono lo stesso digest completo.

La variante Docker usa lo stesso smoke test, con un socket e la CLI
che raggiunge quel daemon. Il suo `DOCKER_CONFIG` deve rendere
Buildx disponibile. Tutti i componenti condividono lo store di prova.

```sh
NANOFAAS_NATIVE_ONE_SHOT_BINARY="$workload" \
NANOFAAS_NATIVE_DEPLOY_CLI="$PWD/target/debug/nanofaas" \
  sh scripts/test-docker-native.sh "$TEST_DOCKER_SOCKET" \
    "$PWD/target/debug/nanofaas-control-plane" "$DOCKER_ADAPTER"
```

Con Docker Engine 20.10.24 e [Buildx 0.13.1](https://github.com/docker/buildx/releases/tag/v0.13.1),
una build `FROM scratch` con `--load --iidfile` ha scritto lo stesso
ID di `docker image inspect --format '{{.Id}}'`; `docker run` ha
avviato l’immagine tramite quell’ID nel daemon di prova. Il checksum
SHA-256 del plugin Linux amd64 verificato contro il file ufficiale è
`3e2bc8ed25a9125d6aeec07df4e0211edea6288e075b524160ef3fd305d3d74c`.
La prova CLI sul binario di `0b4e6ed` raggiunge lo stesso rifiuto del
flag osservato con Podman. Il passaggio completo via deploy richiede
la correzione in corso.
La variante Docker CLI preesistente ha completato registrazione,
invocazioni, recupero dopo riavvio e cancellazione con l’SDK originale.
