# NanoFaaS component model

The [machine-readable inventory](components.json) describes functional ownership. A
module can span several compilation targets. A single target can also compile
multiple modules. The CLI and the server are applications. Only optional
features have a selection descriptor. Mandatory features have no selection
switch. The two repositories carry a copy of the inventory so a sparse build
never requires its sibling.

## Migration by responsibility

Paths in the table are relative to the repository, with core under
`platform/control-plane/core`, libraries under `platform/libs` and features
under `platform/modules`.

| Responsibility | Java before | Rust before | Shared destination |
| --- | --- | --- | --- |
| Bootstrap, wiring, lifecycle | control-plane/app | control-plane/app | platform/control-plane/app |
| Registration, catalog and public SPI | core/services, core/api, app/registry | core/core-api, core/core-services, app/src/core/catalog | core/core-services, contracts under api |
| Execution, retry, admission | core/execution-runtime, app/service | core/execution-runtime, app/src/core/invocation | core/execution-runtime |
| Sampling, history, metrics query | core/metrics, app | app/src/core/observability | core/metrics |
| HTTP routing, binding and OpenAPI | app/api, app/src, app/build.gradle | core/core-api/api/http.rs, app/src/core/http and build.rs | core/http |
| Queue engine | libs/scheduler | libs/scheduler | libs/scheduler |
| Wire model | shared/java/common | crates/protocol | libs/protocol |
| Managed execution primitives | libs/deployment/container-runtime, core/deployment-api | core/execution-runtime | libs/container-runtime |
| Numerical Holt update | modules/forecasting | libs/forecasting | libs/forecasting-math |
| Containerd client | external Java package | crates/containerd | libs/containerd in Rust |
| Cluster envelopes | external ScaleCube | crates/scalecube-wire | libs/scalecube-wire in Rust |
| Provider implementations | modules/deployment-provider/{container,containerd,k8s} | modules/*-deployment-provider | modules/*-deployment-provider |
| CLI composition | clients/cli | crates/cli | clients/cli |
| Containerd diagnostic | external | crates/containerd/cli | tools/containerd-probe in Rust |
| Recipe build tooling | Gradle plugin, tools/build-tests | xtask | external Gradle plugin and tools/xtask in Rust |

The old layout gave scheduler and transport libraries empty command lists,
put function management and client settings inside low-level libraries and
made the server host and extensions co-own HTTP composition. The module
that supplies a handler owns decisions and state. HTTP composes the selected bindings and fragments.
The shared contribution in `platform/modules/managed-deployment` owns the
replica and resource routes, their OpenAPI fragment and the `fn replicas`
and `fn resources` commands. Selecting Docker, containerd or Kubernetes
includes this contribution once. A recipe with no provider omits it.
The contribution has no selection descriptor of its own.

## Functional inventory

The four mandatory owners are `core-services` (registration, function catalog
and deployment requests), `execution-runtime` (invocations and execution
status), `metrics` (recording and queries) and `http` (transport, capabilities
and the published contract). Their command groups are always present.
The same thirteen optional IDs apply before and after the migration.

| Optional ID | Server responsibility | CLI contribution |
| --- | --- | --- |
| async-queue | Asynchronous invocation admission | enqueue |
| autoscaler | Replica scaling decisions | None |
| build-metadata | Build identity | build-metadata |
| concurrency-control | Concurrency limits based on observations and forecasts | None |
| container-deployment-provider | Docker deployment | None |
| containerd-deployment-provider | Containerd deployment | None |
| forecasting | Workload forecast and trace management | forecast |
| forecasting-wasm | WebAssembly forecast algorithm | None |
| k8s-deployment-provider | Kubernetes deployment | None |
| offload | Remote forwarding and one-shot coordination | offload |
| p2p-discovery | Peer membership and messaging | p2p |
| runtime-config | Runtime configuration and validation | control-plane config |
| sync-queue | Synchronous admission and rejection policy | invoke rejection details |

Select at most one deployment provider. Autoscaling and concurrency control
require at least one queue. Concurrency control and the WebAssembly adapter
require forecasting. Offload can forward without the one-shot dependencies.
Descriptors and their resolvers enforce the selection rules.

Use `-PcontrolPlaneModules=none` in Java or `--preset core` in Rust for
the minimal server. Bare Gradle discovery selects the nine features with
`defaultEnabled=true`. The equivalent Rust preset is `java-default`.
It lists its inputs explicitly to support partial checkouts. A full checkout
test compares that selection to every descriptor. A bare Cargo server build
starts without features. Both CLIs require a recipe. Use the same module selection for server and CLI.

The two applications are the control plane and the CLI. Java uses
`tools/build-tests` for build verification and `tools/native-java` for image
packaging. Rust uses `tools/xtask` for builds and verification,
`tools/architecture` for the source audit, `tools/containerd-probe` for
diagnostics, `tools/java-oracles` and `tools/nanolab-oracles` for reference
behavior, and `tools/{client-probes,kubernetes-exec-process-probe,kubernetes-native-auth-probe,probes}`
for integration and runtime checks. The Gradle settings plugin is shared
build tooling maintained in its own repository.

## Allowed production dependencies

| Consumer | Allowed dependencies |
| --- | --- |
| Server | Mandatory implementations, selected optional implementations, libraries and contracts |
| CLI | CLI contributions, wire types and client transport |
| Mandatory and optional features | Their own contracts, other public contracts and libraries |
| Contracts | Lower-level contracts and wire types |
| Libraries | Libraries and public value contracts, never server implementations |
| Tools and tests | Public APIs and the subject under test, never a production dependency |

Cycles are forbidden. HTTP and metrics adapters that require process state
compile in the server target. The owner is their source directory. The
server supplies the state to those adapters. The library graph excludes
application-specific startup, route registration and command registration.
No provider or queue engine is required to run the core. The seven optional
CLI contributions include the sync queue's handling of a rejection on
`invoke` and the selected metadata command. The remaining six features
have no commands. The inventory records ownership of command groups,
not every leaf or alias.

The JVM retains its public package names for external modules, reflective
access and native-image metadata. Rust exposes crate names with a
`nanofaas-` prefix and underscores in imports. Transport and container
client libraries supplied by third parties in Java have no local mirror.
The Rust containerd probe has a separate manifest so its executable and
test dependencies stay outside the client library.

## Paths and build identifiers

```text
platform/
  control-plane/
    app/
    core/{core-services,execution-runtime,http,metrics}/{api,cli,src,tests}/
  modules/<id>/{api,cli,src,tests}/
  libs/<name>/{api,src,tests}/
clients/cli/
tools/
```

Java project IDs changed from `:common` to `:protocol`, from
`:control-plane-api` to `:core-api`, and from `:container-deployment-runtime`
to `:container-runtime`. The latter exports the distinct provider contract
`:deployment-provider-api`. Every selected Java feature uses
`:<module-id>-api`, including `:p2p-discovery-api` (previously `:p2p-api`).
In Rust the public SPI still has package name
`nanofaas-core-api`. Host-bound code is compiled by the consuming application
using source sets or Rust module paths. This preserves static linking and
avoids adding server dependencies to the CLI. The settings plugin reads
`platform/control-plane/core/http/api/openapi/core.yaml` and the selected
fragments. Java and Rust share byte-identical built-in `module.properties`
files, including the `cli` flag. For features with `cli=false`, the CLI
directory documents how the feature is configured. Neither language includes
a command implementation, a stub or a CLI test for such a feature.

Rust still compiles the public container primitives through the execution
runtime crate. Provider crates consume its public modules. Storage helpers
are exported by the core services crate. This makes source ownership and
Rust visibility important even where the Cargo edge is shared. In Java the
corresponding API projects and source sets give Gradle finer granularity.
Rust handler signatures use Axum extractors. The HTTP module attaches the
handlers to routes. In Java Spring reads the mapping annotations on HTTP
interfaces implemented by the handlers. Tests exercise these bindings on
the wire in addition to checking source ownership.

The host projects target NanoFaaS Gradle plugin 0.4.0. For development, place
`nanofaas-gradle-plugin` next to the host checkout or pass its absolute path
via `-PnanofaasPluginDir`. Both hosts pin `nanofaasPluginVersion`.
For builds in a temporary directory, export the corresponding
`ORG_GRADLE_PROJECT_nanofaasPluginDir` variable. The two hosts do not load
each other's sources. Source-only CI and container builders need the plugin
artifact after release.

Run `python3 scripts/check_components.py` from either full checkout. An
explicit `--peer ../other-checkout` also compares both inventories and the
selection constraints on disk. The peer comparison is opt-in.
See the [local verification record](verification-2026-12-29.md) for measured
results and limits.
