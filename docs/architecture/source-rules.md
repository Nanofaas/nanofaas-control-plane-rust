# Source-boundary rules (version 24)

Version 12 confined the containerd recovery codec to its shared metadata key.
Version 13 adds one narrow containerd facade edge: the serialized catalog
coordinator may privately import `containerd_lifecycle`. Direct recovery-codec
imports and facade re-exports remain forbidden.
Version 14 lets that facade privately import and call the existing local
runtime readiness and address helpers. The catalog coordinator reaches
them through the facade.
Version 15 also allows the application state to import the containerd facade
privately to install the configured provider.
Version 16 allows invocation to privately import the same lifecycle facade for
ordinary multi-replica admission. Codec and replica imports and facade
re-exports remain forbidden.
Version 17 checks the P2P TCP transport boundary.
Version 19 grants the catalog coordinator and startup state private access to
`deployment_provider/managed.rs`. This provider adapter may privately call
`kubernetes_provider` and `docker_lifecycle`. It inherits the ban on imports
from the application or catalog storage, which the nested module fixture exercises. These edges
serve the current concrete composition and can be removed when composition
installs providers through their contract without calling the adapter.
This document owns the source-rule contract. The executable tool is
`tools/architecture`. The broader architecture contract is in
`docs/architecture/README.md`.

The containerd recovery planner is private to the deployment provider family.
The startup composition in `state.rs` uses the journaled provider API to
preflight and recover attempts, and owns the durable catalog saves. The
nested fixture rejects direct access from `state.rs` to the native planner.
Shared provider utilities live under `deployment_provider/shared/`. The
local provider rule still restricts the Docker and containerd use of process,
readiness, port and one-shot helpers.

Version 20 registers the moved forecasting, forecasting-WASM, concurrency,
P2P and offload implementations under their existing owners. Forecasting's
read contract can use the execution-runtime generation identity. The two
cross-module clients in offload use the forecast read and P2P application route
contracts. `existing_module_wiring` names the remaining composition and
adapter edges by file. `existing_module_reexport` preserves the existing
intra-owner facades and the public `config::ForecastProvider` path. Move a
caller to an API before removing its wiring exception. The fixture accepts
an offload import of the P2P route contract and rejects an import of the
membership implementation from the same file.

Version 21 makes capacity use the concurrency-control API for state and
calculations. The numeric implementation and governor stay private to their
owner, with the existing governor startup connection. The HTTP router uses
`InboundHop` and the ordinary offload target contract. Its direct import of
the offload HTTP implementation is forbidden. Forecasting supplies the
Oracle router from its own store and exposes the validated selection value to
runtime configuration. Fixtures reject direct imports of the concurrency
formulas by capacity and of the offload HTTP implementation by the router.

Version 22 uses the provider replica observation contract for Kubernetes,
Docker and containerd. The catalog checks generation and commit state before
accepting a containerd observation, and the provider rechecks the exact
tracked membership. The server composes P2P and offload. Offload uses the
P2P application transport and endpoint views from `p2p_api`. The nested
fixture forbids offload from importing the membership runtime directly.

## Scope

The checker evaluates source-visible dependency syntax extracted by
`archunit 0.0.4`: private `use`, `pub use`, `mod`, `extern crate`, qualified
paths, and visible macro/attribute paths. It does **not** build a type graph, a
call graph, or evaluate runtime reachability.

## Source ownership

The [current package layout](selected-modules.md) places module code in
`platform/modules/<id>` and shared packages in `platform/control-plane/core`.
`scripts/check_selected_crates.py` checks the selected manifests and imports.
The repository audit adds all present packages to a disposable workspace.
The rules below use historical logical owner names. The checker maps moved
files to those owners where supported. Unresolved edges remain unverified.

Version 24 separates `modules/<owner>/cli/` from server code within the same
owner. Resolved server-to-extension and extension-to-server imports are forbidden,
including declarations from the server root. The CLI declares its own sources
using Rust path attributes. File placement alone cannot establish which Cargo
target compiles a file. The architecture self-test checks descriptors, Java
hashes, Cargo features and extension directories. Recipe tests exercise the
compiled CLI. See the [extension inventory](../testing/cli-recipes.md).

Version 23 originally checked the following locations under `crates/control-plane/src/`.
An unregistered production source is fatal, including a new file beside
`lib.rs`. Test targets still contribute extraction diagnostics.

| Location | Responsibility |
| --- | --- |
| `lib.rs`, `main.rs` | Module declarations, public entry points and executable startup |
| `bootstrap/` | Server, state assembly and startup input |
| `core/api.rs` | Kernel extension contract |
| `core/http/` | HTTP router in `api.rs`, management and OpenAPI |
| `core/catalog/` | Catalog, codec, coordination, registry and resolution |
| `core/config/` | Configuration |
| `core/invocation/` | Admission, input, capacity, idempotency, rate limits and retries |
| `core/transport/` | HTTP pool, response body cache and text decoding |
| `core/observability/` | Timers, log events, and the metrics of the core: process, inbound HTTP, invocations and replica reads. Each module writes its own |
| `shared/` | Low-level utilities with no resolved imports of application or module code |
| `modules/<owner>/` | 12 registered owners including the mandatory execution runtime and the deployment provider family |

The six core directories share a single core owner. The execution runtime
owns queue storage and pending work. The provider family owns process and
CPU helpers, and offload owns its Java JSON compatibility code.
The async queue and WASM forecasting owners reserve API paths for future contracts.

Bootstrap can assemble core services. Implementation code can read shared
utilities and configuration. Existing reverse dependencies on state, HTTP,
catalog, invocation and observability are listed in `application_edge_allowed`.
The catalog may re-export only `crate::atomic_file::test_hooks` from the atomic
writer for inline fault injection. The checker sees the path even inside
`cfg(test)` and cannot verify that the attribute is present.

## Rule table

File names below identify logical modules. See the ownership map for physical paths.

| Rule | Source | Forbidden internal target |
| --- | --- | --- |
| `module-contract-boundary` | Registered production sources | Cross-owner implementation imports and re-exports. Core API may use execution-runtime and deployment-provider APIs. Sync-queue, offload and forecasting APIs may use execution-runtime API. The HTTP router can install the build-metadata route. |
| `runtime-to-kubernetes` | Production files except `kubernetes_*.rs` | `kubernetes_*.rs`. `lib.rs` may use only `mod`; every other syntax kind is a violation. |
| `kubernetes-to-application` | `kubernetes_*.rs`, the Kubernetes owner and `deployment_provider/managed.rs` | `{api,state,catalog_coordinator,invocation,queue,registry}.rs`. `resolve` and the protocol crate remain allowed. |
| `catalog-to-orchestration` | `catalog.rs` | `{api,catalog_coordinator,invocation,capacity,queue,registry,state,scheduler,scheduler_engine,scheduler_worker,concurrency_control,concurrency_governor,managed_replica_pool,pending_work}.rs` and `kubernetes_*.rs`. |
| `http-pool-to-application` | `http_pool.rs` | The same orchestration/application set as `catalog-to-orchestration`, plus `kubernetes_*.rs`. |
| `local-provider-boundary` | Production files | Docker runtime, lifecycle and helpers and `containerd_*.rs` are private to their respective providers. Containerd may reuse the `cli_command` process runner. Its lifecycle facade may privately use the shared one-shot slot, port and readiness primitives. The CNI attachment store may reference only `atomic_file`, and the containerd recovery codec may reference only `deployment_result`, among other internal modules. The application `state`, serialized `catalog_coordinator` and dispatch `invocation` may privately import `containerd_lifecycle` through `use` only. Direct recovery-codec imports and facade re-exports fail. Other cross-provider edges and provider references to catalog storage or the six application modules above fail. `runtime-to-kubernetes` also forbids local-to-Kubernetes references. `lib.rs` may declare the local modules through `mod`. |
| `concurrency-policy-boundary` | `concurrency_control.rs` and `capacity.rs` | The formula module cannot reference the application modules from `catalog-to-orchestration`. Capacity uses the controller state and methods from the API. It cannot reference the formula implementation or `concurrency_governor`. |
| `numeric-leaf-boundary` | `{catalog_codec,delivery_body_cache,flow_units,forecast_model,forecasting_holt,invocation_input,offload_auction_memory,offload_bids,offload_solver,scaling_decision}.rs` | All other internal modules except `catalog_codec → {bounded_json,catalog,java_text,resolve}`, `forecast_model → forecasting::api`, `invocation_input → config`, `offload_solver → java_text` and `scaling_decision → {java_text,spring_number}`. External Cargo edges are outside this source rule. |
| `auction-state-boundary` | `offload_auction_state.rs` | All other internal modules except `java_text`, `offload_auction_memory`, `offload_bids` and `offload_solver`. External Cargo edges are outside this source rule. |
| `auction-inbox-boundary` | `offload_round_inbox.rs` | All other internal modules except `offload_auction_codec`. Inline `cfg(test)` references count. The end-to-end auction test under `tests/support` is outside the named source selector. |
| `p2p-transport-boundary` | `p2p_transport.rs` | All other internal modules except `p2p_frame`. Inline `cfg(test)` references count. |

Review the rule table when adding a module. The numeric leaf rule allows only the
named resolved internal edges. The other rules use the
explicit forbidden targets listed above.

Three callers own managed lifecycle and dispatch. `state`, `invocation` and
`catalog_coordinator` may privately import or directly reference
`kubernetes_provider` and `docker_lifecycle` so the composition
root can install the concrete provider, each physical attempt can reserve a replica,
and the coordinator can serialize its lifecycle. Direct access to Engine,
per-function Docker providers and Kubernetes internals remains forbidden. `api`,
`registry`, `catalog` and `http_pool` remain forbidden to reach the provider;
provider code remains forbidden to reach application modules.
The fixture exercises both directions and the Kubernetes boundary.
It allows structural module declarations, imports within each local provider
and CNI access to `cli_command`. It also allows the coordinator's private
`containerd_lifecycle` import and rejects a direct `containerd_recovery`
import or a coordinator re-export of the lifecycle facade. It rejects both
directions between Docker Engine and CNI, API access to CNI, CNI access to
application state and re-exports of the Docker facade by an authorized caller.
The fixture also rejects codec access to CNI and catalog storage and
registry access to the codec. The registry and codec may both read the
shared metadata key from `deployment_result`.
The adapter and helpers appear in source checks under `cfg(test)`, including
when they have no production Cargo feature. The existing extraction limits for
macros and unresolved references apply to this rule.

## Command and exit status

```sh
CARGO_NET_OFFLINE=true CARGO_TARGET_DIR=target/architecture-evaluation/archunit-build \
  cargo test --manifest-path tools/architecture/Cargo.toml --locked --offline

CARGO_NET_OFFLINE=true CARGO_TARGET_DIR=target/architecture-evaluation/archunit-build \
  cargo run --manifest-path tools/architecture/Cargo.toml --locked --offline -- . --json
```

`tools/architecture` has its own lockfile and workspace marker; it is not part
of any product dependency graph. Set `CARGO_NET_OFFLINE=true` for archunit's
internal Cargo metadata process too; the shared entry script does this. The CLI
accepts an optional root path and
`--json` (JSON is always emitted); it runs every rule. Tests select
individual rules through the library API. Exit status is `1` for violations,
fatal extraction or rule-selection conditions, or a failed project load.

## Dichiarazioni HTTP e OpenAPI

Il test `openapi_route_declarations` usa il parser sintattico Rust già disponibile
negli strumenti di architettura. Scorre `platform/control-plane/app/src` e le
directory `src/` e `api/` dei moduli, del core e delle librerie. Le rotte pubbliche
sono ammesse in `core/http/src/` e `core/http/api/mod.rs`.
Il controllo confronta le chiamate `.route(path, methods)`
riconoscibili con l'unione dei frammenti versionati in `core/http/api/openapi` e `platform/modules/*/openapi`.
Accetta path letterali e costanti stringa dello stesso file, legge le catene
esplicite dei verbi e confronta la struttura degli URL ignorando solo il nome
dei parametri. Le esclusioni riguardano il prefisso interno, il documento
OpenAPI stesso e le route Actuator del listener di management.

La scansione include le dichiarazioni sorgente dei moduli opzionali ed esclude
i moduli marcati direttamente con `#[cfg(test)]`. I test dei profili compilati
verificano quali route sono attive e cosa restituisce il documento composto.
La scansione lascia fuori le espansioni di macro, il codice generato, i file
fuori dalla cartella indicata e le registrazioni tramite API diverse da
`.route`. Non risolve la composizione di router o il dispatch dentro gli
handler. I due suffissi `:invoke` e `:enqueue` sono l'unica corrispondenza
esplicita per il POST condiviso e hanno prove HTTP dedicate.

La fixture negativa controlla una route senza voce OpenAPI, un verbo aggiunto
a una route documentata e due dichiarazioni presenti in forme che il test
non può risolvere.

```sh
cargo test --manifest-path tools/architecture/Cargo.toml --locked --offline --test openapi_route_declarations
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features build-metadata,runtime-config --test openapi_routes
```

## Diagnostics policy

The checker fails on:

- project-load failures;
- `read-file`, `parse-file`, `missing-module`, `ambiguous-module`,
  `module-cycle`, `invalid-path-attribute`, and `ambiguous-reference`
  diagnostics;
- an `unknown-reference` whose subject begins with `crate::`, `super::`, or
  `self::`;
- a selected rule that matched zero source files;
- an empty rule selection;
- a nested production source layout under `platform/control-plane/app/src/`.

Every other diagnostic is surfaced with a total and per-kind count, and up to
20 samples. The report sets `other_diagnostics_unverified` and never claims
that those references are clean. The initial repository baseline was 3954
`unknown-reference` diagnostics; the A1 bootstrap review reports 3969 (mostly
`Self` and method/type paths), no fatal diagnostics, and no rule violations.
Counts are observations, not a threshold. See the [v2 correction](../reviews/2026-12-04-architecture-reexport-guard.md).
Use the report's per-rule source counts for the selected revision.
CLI, protocol and `xtask` sources are outside these component rules.

Known extraction limits:

- `cfg(test)` and `cfg(feature = "...")` branches are combined, not evaluated.
  A reference in an inline `cfg(test)` block in a production file is therefore
  reported like production syntax. Test files under `tests/` are excluded by
  path, but inline test modules cannot be distinguished at file granularity.
- Macro body tokens are not parsed. A dependency that appears only inside a
  `macro_rules!` body is not detected; the fixture asserts this known gap rather
  than pretending it is covered.
- Re-export consumers may resolve to the re-exporting file rather than the
  implementation. Version 2 forbids provider `pub use` in the composition root,
  closing this demonstrated bypass without a custom resolver. No such re-export
  exists in current product code.
- Generated code is outside extraction.
- The rules are file-level import/path checks, not type or call-graph checks.

## Fixtures

`tools/architecture/fixtures/` contains standalone Cargo projects. The
integration tests run real archunit extraction and the same evaluator as the
repository check.

| Fixture | Expected result |
| --- | --- |
| `concurrency_policy_violation` (numeric leaves) | Detects scaling decision reaching capacity and both a test-only forecast model and the shared Holt implementation reaching the governor. |
| `clean` | All ten rules pass and `lib.rs` can declare the modules. |
| `reexport_bypass` | Provider re-export in `lib.rs` is forbidden, preventing a downstream `crate::Client` reference from hiding its implementation origin. |
| `direct_forbidden` | One `runtime-to-kubernetes` `use` violation. |
| `aliased_use` | One `runtime-to-kubernetes` `use` violation through an alias. |
| `qualified_path` | One `runtime-to-kubernetes` path-reference violation. |
| `lib_use_forbidden` | One `runtime-to-kubernetes` violation for a non-structural `use` in `lib.rs`. |
| `cfg_test` | The inline `cfg(test)` reference is reported (combined cfg branches). |
| `cfg_feature` | The `cfg(feature)` reference is reported. |
| `macro_blindspot` | No violation and no extracted path from the macro body; the gap is explicit. |
| `invalid_syntax` | Fatal `parse-file` diagnostic. |
| `empty_selector` | Fatal empty-selector condition. |
| `empty_rule_selection` | Evaluated with `rules = []`; fatal `no rules selected`. |
| `nested_layout` | Fatal unsupported nested source layout, including the relocated file. |
| `tests_excluded` | A resolved test-support reference exists in extraction but is excluded from the runtime rule. |
| `application_violations` | One exact violation each for the Kubernetes, catalog, and HTTP-pool boundaries. The P2P transport rule reports a test-only import from the membership service and permits the frame-codec import. |
| `concurrency_policy_violation` | Two violations for formula code importing capacity and capacity importing the governor. |

## Exceptions and non-goals

The Kubernetes facade exceptions are the three owners listed above.
The architecture review records the resolution of the original dependencies
between capacity and invocation or concurrency control.
