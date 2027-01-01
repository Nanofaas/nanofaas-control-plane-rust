# NanoFaaS · Rust control plane

[![CI](https://github.com/Nanofaas/nanofaas-control-plane-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/Nanofaas/nanofaas-control-plane-rust/actions/workflows/ci.yml)
[![Java CLI contract](https://github.com/Nanofaas/nanofaas-control-plane-rust/actions/workflows/cli-api.yml/badge.svg)](https://github.com/Nanofaas/nanofaas-control-plane-rust/actions/workflows/cli-api.yml)
[![Rust 1.100.1](https://img.shields.io/badge/Rust-1.100.1-b7410e)](rust-toolchain.toml)
[![MIT license](https://img.shields.io/badge/license-MIT-2563eb)](LICENSE)

NanoFaaS is a modular **Function-as-a-Service (FaaS)** platform. Register an
HTTP service you already run or deploy a container image on Kubernetes, Docker
or rootless containerd. Invoke either through the same API.

This repository contains the **Rust control plane and CLI**. The server runs
as one Tokio process. The default Cargo build dispatches requests directly
to HTTP endpoints. Choose from 13 optional modules to add scheduling, scaling
and managed deployments to the same binary.

[Quick start](#quick-start) · [Architecture](#architecture) · [Modules](#modules) · [Deployment](#deployment) · [Documentation](#documentation) · [Project site](https://nanofaas.github.io/)

> [!IMPORTANT]
> Run a single control plane on a trusted network. NanoFaaS has no built-in
> authentication. The function catalog persists to disk by default, but queued
> requests and execution records are lost on restart.

## Quick start

Run the Rust `word-stats` function and invoke it through NanoFaaS. This uses
the same input as the [Java quick start](https://github.com/Nanofaas/nanofaas-control-plane-java#quick-start)
so you can compare the results.

You need **Git, JDK 25, rustup, a C toolchain and a POSIX shell**. Keep ports `8080`
(API), `8081` (management) and `9090` (function) free. The example runs
without Docker.

### 1. Build the server, CLI and example

Start in an empty directory. Cargo uses the [pinned Rust toolchain](rust-toolchain.toml)
and downloads the function's [Rust SDK](https://github.com/Nanofaas/nanofaas-sdks/tree/main/sdks/rust)
at the revision in its lockfile.

```bash
git clone https://github.com/Nanofaas/nanofaas-control-plane-rust.git
git clone https://github.com/Nanofaas/nanofaas-functions.git
cd nanofaas-control-plane-rust
cargo build --locked -p nanofaas-control-plane
./gradlew assembleRecipeCli -Precipe=recipes/cli-core.yaml -PrecipeCliOutput=target/cli-core
cargo build --locked --manifest-path ../nanofaas-functions/functions/word-stats/rust/Cargo.toml \
  --target-dir target/word-stats
```

### 2. Start both processes

Run each block in a separate terminal from `nanofaas-control-plane-rust/`.

**Terminal 1 · Control plane** — use a temporary in-memory catalog to keep the
demo separate from existing registrations. Leave `NANOFAAS_REGISTRY_PATH` unset.

```bash
target/debug/nanofaas-control-plane --experimental-in-memory
```

**Terminal 2 · Function** — the Rust SDK listens on all IPv4 interfaces.
Run this example on a trusted development host and keep port `9090` private.

```bash
PORT=9090 target/word-stats/debug/word-stats
```

### 3. Register and invoke

Wait for `http://127.0.0.1:8081/actuator/health` to report `UP` and
`http://127.0.0.1:9090/health` to report `ok`.

In a **third terminal**, run the following from `nanofaas-control-plane-rust/`.
Set `executionMode` explicitly. The default is `DEPLOYMENT`, which requires
a provider. In `EXTERNAL` mode the server calls `endpointUrl` directly and
never pulls the named image.

```bash
cli=target/cli-core/cli/nanofaas
api=http://127.0.0.1:8080
manifest=$(mktemp)
cat > "$manifest" <<'YAML'
name: word-stats
image: nanofaas/rust-word-stats
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:9090/invoke
YAML

"$cli" --endpoint "$api" fn apply -f "$manifest"
"$cli" --endpoint "$api" invoke word-stats -d '{"text":"to be or not to be","topN":2}'
```

The CLI returns an `executionId`, a `status` of `success` and the following
`output` object. Both “be” and “to” occur twice.

```json
{
  "averageWordLength": 2.17,
  "topWords": [
    { "count": 2, "word": "be" },
    { "count": 2, "word": "to" }
  ],
  "uniqueWords": 4,
  "wordCount": 6
}
```

Remove the registration and temporary manifest, then stop both processes
with **Ctrl+C**.

```bash
"$cli" --endpoint "$api" fn delete word-stats
rm "$manifest"
```

## Architecture

For a synchronous call, clients send `POST /v1/functions/{name}:invoke`.
The same API reaches an existing HTTP service (`EXTERNAL`) or replicas
that a deployment provider creates from an image (`DEPLOYMENT`).

```mermaid
flowchart LR
    client["CLI or HTTP client"] --> api["Invocation API"]
    subgraph server["Rust control plane"]
        api --> dispatch["Dispatch"]
        api --> queue["Optional scheduler"]
        queue --> dispatch
        catalog["Function catalog"] --> dispatch
    end
    dispatch -->|EXTERNAL| endpoint["Your HTTP endpoint"]
    dispatch -->|DEPLOYMENT| replicas["Managed replicas"]
```

The CLI wraps raw input in the HTTP request's `input` field. The server
resolves the function, applies admission limits and dispatches the request.
With `async-queue`, clients can use `:enqueue` and retrieve the result by
execution ID. A core-only build returns HTTP 501 for `:enqueue`.

Read `/openapi.yaml` on port `8080` for the running build's contract.
The server combines the [core API](platform/control-plane/core/http/api/openapi/core.json)
with the selected modules' routes. Health and [Prometheus metrics](docs/testing/observability-progress.md)
use the management listener on port `8081`.

## Building

Use Cargo for development and `xtask` to check the module selection
before building a distribution. The `core` preset includes no optional modules.
The `java-default` preset selects nine, including the Kubernetes provider.

```bash
cargo run --locked -p xtask -- modules list
cargo run --locked -p xtask -- modules validate --preset java-default
cargo run --locked -p xtask -- modules validate \
  --modules container-deployment-provider,async-queue,autoscaler
```

For a verified binary and `artifact-manifest.json`, use a clean checkout,
Python 3.11+ and a new or empty output directory. Fetch dependencies before
the offline verification step.

```bash
cargo fetch --locked
cargo run --locked -p xtask -- build --preset core --verify --profile release --output artifacts/core
```

### Modules

The last column shows what the **`java-default` preset** includes.
Every module is opt-in for a plain Rust server build.

| Module | What it adds | `java-default` |
| --- | --- | :---: |
| `k8s-deployment-provider` | Kubernetes deployments and services | Yes |
| `container-deployment-provider` | Managed containers on a Docker-compatible host | No |
| `containerd-deployment-provider` | Rootless containerd on Linux | No |
| `async-queue` | Per-function queues and asynchronous invocation | Yes |
| `sync-queue` | Shared scheduling and backpressure for synchronous calls | Yes |
| `autoscaler` | Replica scaling based on workload metrics | Yes |
| `concurrency-control` | Fixed, adaptive or budgeted concurrency limits | Yes |
| `forecasting` | Per-function arrival rate forecasts | Yes |
| `forecasting-wasm` | WebAssembly forecasting algorithms | No |
| `offload` | Forwarding synchronous requests to a remote NanoFaaS instance | Yes |
| `p2p-discovery` | Peer discovery and messaging | No |
| `runtime-config` | An opt-in API for changing settings at runtime | Yes |
| `build-metadata` | An endpoint for inspecting build details | Yes |

Select at most one deployment provider. Both `autoscaler` and
`concurrency-control` need a queue module. Include `forecasting` explicitly
when selecting `concurrency-control` or `forecasting-wasm` with `xtask`.
See [module selection rules](docs/architecture/selected-modules.md).

<a name="cli-selezionata-dalla-ricetta"></a>

### Distribution recipes

The [Gradle plugin](https://github.com/Nanofaas/nanofaas-gradle-plugin)
uses JDK 25 and schema v3 recipes to assemble a server or a CLI with matching
extensions. Building the CLI requires a recipe, including for the core-only
command set. Selecting Docker, containerd or Kubernetes adds `fn replicas`
and `fn resources` together with their HTTP routes. A plain workspace build
skips the CLI. For example, validate the core recipe and build the offload CLI
without compiling the server.

```bash
./gradlew validateRecipe -Precipe=recipes/core.yaml
./gradlew assembleRecipeCli -Precipe=recipes/cli-offload.yaml -PrecipeCliOutput=target/cli-offload
```

Use a new or empty output directory. This recipe writes the executable to
`target/cli-offload/cli/nanofaas` and records its location in `distribution.json`.
See [CLI recipes and commands](docs/testing/cli-recipes.md).

## Deployment

| Goal | Start here |
| --- | --- |
| Connect an existing HTTP service | [SDK compatibility](docs/testing/sdk-compatibility-progress.md) and [example functions](https://github.com/Nanofaas/nanofaas-functions) |
| Run a local stack with Prometheus | [Rust demo recipe](https://github.com/Nanofaas/nanofaas/blob/main/recipes/local-demo-rust.yaml) and [Docker Compose](https://github.com/Nanofaas/nanofaas/tree/main/deploy/compose) |
| Deploy on Kubernetes | [Autoscaler recipe](recipes/kubernetes-autoscaler.yaml) and [Helm chart](https://github.com/Nanofaas/nanofaas/tree/main/deploy/helm/nanofaas) |
| Run rootless containerd on Linux | [Containerd recipe](recipes/containerd.yaml) and [runtime requirements](docs/ROADMAP.md#candidato-containerd) |
| Forward work between peers | [Docker one-shot recipe](recipes/docker-one-shot.yaml) and [offload protocol](docs/testing/one-shot-offload-actuation.md) |

Build mixed distributions such as `local-demo-rust` from the
[platform repository](https://github.com/Nanofaas/nanofaas). The local
recipes here build the Rust server and CLI. The containerd provider requires
Linux and `protoc`.

The host binary listens on loopback by default. In a [packaged image](packaging/Dockerfile.rust),
the Gradle plugin binds both listeners to all interfaces when the recipe omits
`controlPlane.args`. Restrict access to both ports. An explicit argument list
replaces those defaults.

### Change the CPU and memory of a running function

A managed function can get other CPU and memory limits while it runs, if it
declares them in `resources.limits`. Its replicas are neither restarted nor
replaced:

```bash
nanofaas fn resources set greet --cpu 1.5 --memory 512
nanofaas fn resources get greet
# {"function":"greet","limits":{"cpu":1.5,"memoryMiB":512},"replicas":3,"appliedReplicas":2}
```

The API is `PUT` and `GET /v1/functions/greet/resources`. The body of the `PUT`
is `{"limits":{"cpu":1.5,"memoryMiB":512}}`.

- Send one limit or both: the one left out stays as it is in force. `cpu` is in
  cores, with at most three decimals. Only limits change. A declared request
  equal to its limit moves with it. A different one stays, and the new limit
  must be greater.
- The declared specification does not change. The new limits are saved beside it
  in the catalog, survive a restart and apply to replicas created later.
- `appliedReplicas` tells how many replicas already run with all the limits.
- An invalid limit answers 400 and changes nothing. Valid ones are saved before
  they are applied: after a 503, repeat the same request to apply them again.

**Lowering the memory.** The kernel kills a process that holds more than its new
limit. A replica that holds as much memory as the new limit, or more, is
therefore left as it is, CPU included, and does not count as applied. Docker,
Podman and containerd answer 503: repeat the request later. Kubernetes answers
200 and retries by itself. The check is not a guarantee, because the replica can
grow right after it.

The file cache counts as memory held, except with the Docker CLI. A function
that reads many files can therefore be refused for a long time, although the
kernel could free that memory.

A runtime that sizes itself at startup, such as a JVM, does not follow the limit:
after a raise its heap keeps the old maximum, and after a cut it can still grow
to it and be killed. A limit too low for the function to start also keeps later
replicas from starting.

| Provider | How the limits reach the replicas |
| --- | --- |
| Docker, Podman | `update` on each container. At least 0.01 CPUs and 6 MiB; on Docker, at most the host's CPU count. The swap limit moves with the memory: equal to it with strict memory, otherwise twice as much |
| Kubernetes | In-place resize of each pod. Needs version 1.33, or 1.34 to lower the memory, and `patch` on `pods/resize` in the control plane's Role. The Deployment keeps the declared limits, so a new pod starts with them and is resized when its endpoint appears |
| containerd | An update of the running task, then of the container's stored spec. At least 0.01 CPUs and 6 MiB |

An active one-shot lease answers `409 REPLICA_CONTROL_OWNED`. On Kubernetes a
request that moves with its limit changes what an HPA on that resource measures:
declare a lower request, or do not combine the two.

### Catalog and upgrades

The default catalog is `build/nanofaas/functions.json`. Set `--catalog-path`
or `NANOFAAS_REGISTRY_PATH` to put it on persistent storage. The flag takes
precedence. Before upgrading, back up the catalog, the module records at
`<catalog-path>.records/` and any containerd CNI cache.

Use the old server to remove legacy `LOCAL` registrations and correct
`timeoutMs` values outside 1–300,000 ms before restarting. For legacy Docker
names without a function hash or containerd v1 ownership records, remove
the registrations and verify cleanup before registering them again on the
new server. See [catalog recovery](docs/testing/catalog-progress.md).

A server from before these changes cannot load a catalog that holds a changed
limit. Before a downgrade, delete those functions and register them again after
it.

<a name="profilo-edge-per-payload-piccoli"></a>

### Edge profile for small payloads

Preview a configuration with 16 API connections, 64 KiB request bodies and
1 MiB per upstream response. The ingress limit also applies to registration,
updates and callbacks. Total memory use also depends on concurrency,
in-flight retries and retained results.

```bash
target/debug/nanofaas-control-plane --dump-config \
  --max-api-connections 16 \
  --nanofaas.invocation-capacity.ingress-body-bytes=65536 \
  --nanofaas.http-client.max-in-memory-size-mb=1
```

Remove `--dump-config` to start the server with these limits.

### Kubernetes function isolation

The provider requests the `RuntimeDefault` seccomp profile for image validation
and function pods. Set `NANOFAAS_K8S_APPARMOR=true` only with Kubernetes 1.31+
and AppArmor enabled on every eligible Linux node. Verify `spec.securityContext`
after replacing pods. These profiles do not provide tenant isolation.
See [supported Kubernetes credentials](docs/reviews/2026-12-04-kubernetes-product-scope.md)
before selecting a kubeconfig that runs an external command.

## Development

Use the repository's Rust toolchain. The default workspace tests cover the
core configuration. The [CI workflow](.github/workflows/ci.yml) tests additional
module combinations separately because deployment providers conflict.

```bash
cargo fmt --all -- --check
cargo test --locked --workspace --no-fail-fast
```

## Documentation

- [Source layout and module boundaries](docs/architecture/README.md)
- [CLI reference](docs/testing/cli-progress.md), [retries](docs/testing/retry-progress.md) and [idempotency](docs/testing/idempotency-progress.md)
- [Java compatibility](docs/testing/2026-12-14-java-parity.md) and [remaining work](docs/ROADMAP.md#composizione-pubblica-e-lavoro-residuo)
- [Release sizes and test coverage](docs/testing/port-acceptance.md), [memory measurements](docs/testing/composition-progress.md#ripetizione-nominale-con-affinità-cpu) and [NanoLab](https://github.com/Nanofaas/nanolab)

## License

[MIT](LICENSE) © Michele Ciavotta
