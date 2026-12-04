# Initial architecture deep review (read-only)

Date: 2026-12-04. Author: DeepSeek bounded audit. Status: advisory review, not
an acceptance decision. Root owns acceptance and independent verification.

## Reviewed scope

Static, read-only inspection of:

- Workspace topology: `crates/protocol`, `crates/control-plane`, `crates/cli`,
  `xtask`; `control-plane/src/lib.rs` module map and feature/`cfg(test)` wiring.
- Production paths: `invocation.rs`, `capacity.rs`, `state.rs`, `catalog.rs`,
  `catalog_coordinator.rs`, `scheduler.rs`, `scheduler_engine.rs`,
  `scheduler_worker.rs`, `queue.rs`, `http_pool.rs`, `registry.rs`,
  `resolve.rs`, `config.rs`, `startup_input.rs`, `api.rs`, `management.rs`,
  `server.rs`.
- Private Kubernetes paths: `kubernetes_client.rs`, `kubernetes_provider.rs`,
  `kubernetes_bootstrap.rs`, `kubernetes_endpoints.rs`,
  `kubernetes_resource_manager.rs`, `managed_replica_pool.rs`,
  `kubernetes_retry.rs`.
- Root note 39 (`.local/m4-integration-root-notes.md:74`) and the frozen D28
  bootstrap scope.

Excluded: CLI internals, protocol-crate internals, SDKs, Java, OpenAPI/build
metadata details, real cluster/VM behavior, and implementation of source
refresh (not dispatched). No source, manifest, SDK or Java edits; no installs;
no other inference. Line count is not used as a complexity/quality metric.

Context: root-reported final D28 codecheck is 1031 core tests (0 failed,
1 ignored), fmt/clippy/stable-hash/tree/SDK262 pass. D28 remains private; source
refresh is not implemented.

## Existing strengths

- **Crate direction.** `crates/cli` and `crates/control-plane` both depend on
  `nanofaas-protocol`; neither depends on the other, and `xtask` is a build tool,
  not a runtime dependency (`crates/cli/Cargo.toml`, `crates/control-plane/Cargo.toml`).
  The protocol crate has no server/runtime/provider dependencies.
- **Single composition root.** `AppState::new` wires registry, capacity,
  invocation, queue and catalog once (`state.rs:198-290`). There is no second
  function registry, provider registry or lifecycle authority.
- **Single mutex authorities.** Capacity has one `Mutex<HashMap<...>>`
  (`capacity.rs:9`, `462-476`); the scheduler engine has one gate
  (`scheduler_engine.rs:16`, `256-272`); the HTTP pool has one destination map
  and one state per destination (`http_pool.rs:287-297`, `750-768`); invocation
  has one inner state (`invocation.rs:998-1017`). Derived maps (pool references,
  provider service index) are caches, not second durable authorities.
- **RAII ownership and bounded queues.** `DispatchLease`, `Lease`,
  `GrantedEntry`, `PendingGuard`, `ExecutionOwnership`, `WatchObserverRegistration`
  and provider `Drop` release owned resources; pool/engine/invocation queues
  have explicit bounds. No sleep-based drain in the main shutdown path.
- **Explicit scope.** Queue modules and K8s private modules are feature/`cfg(test)`
  gated in `lib.rs:47-117`, `123-155`, `199-200`; K8s dependencies are
  dev-dependencies, so the normal core graph stays Kubernetes-free.
- **Minimal extension seams.** Only `SchedulingIndex`
  (`scheduler.rs:118`), `EngineDispatch<T>` (`scheduler_engine.rs:96`) and
  `GenerationGate` (`invocation.rs:1043`) are traits; they are used by concrete
  adapters, not a speculative plugin framework. No provider trait or crate layer
  was invented.
- **Clear lifecycle ownership.** `AppState::begin_shutdown`/`join_shutdown`
  (`state.rs:624-720`), catalog coordinator join (`catalog_coordinator.rs:232-250`),
  queue worker close (`queue.rs:679-697`) and pool close
  (`http_pool.rs:565`, `1237-1270`) separate admission closure from physical
  ownership.
- **HTTP pool isolation.** Caller-owned maintenance future, weak references,
  RAII leases, bounded pending acquisitions and one static TLS provider
  (`http_pool.rs:404-447`, `721-747`). No background task or second pool owner.

## Findings (prioritized, 5)

### 1. Blocker — bootstrap source snapshot is not atomic (double-read / UTF-16 panic race)

`kubernetes_bootstrap.rs:268-301` reads the candidate file for filtering and
the odd-length UTF-16 guard (`303-309`), then calls native
`Kubeconfig::read_from` (`298`), which reopens the path. D28 additionally reads
the selected raw CA before native conversion (`207-229`) while native
`Config::from_custom_kubeconfig` (`130-133`) rereads TLS material. A concurrent
file replacement can therefore bypass the precheck. Native kube 5.2.0
`read_path` (pinned source `.local/m4-kube-source/kube-client-5.2.0/src/config/file_config.rs:595-619`)
uses `chunks(2)` and indexes `chunk[1]`, so an odd-length UTF-16 BOM introduced
between reads can panic. The same double-read means CA replacement/deletion can
spuriously fail bootstrap after a valid strict snapshot was computed. Root note
39 already records this. Static malformed regressions do not prove rotation
safety.

**Recommendation:** when source refresh is factored, parse from one byte
snapshot with native relative-path handling, or document and test the precise
remaining limitation. Do not add a custom YAML parser or temporary credential
files. Treat this as a gate before public bootstrap/source-refresh acceptance.

### 2. Advisory — `capacity` ↔ `concurrency_control` cycle and responsibility mix

Under `concurrency-control`, `capacity.rs:32-35` imports the pure policy types
and functions (`AdaptiveState`, `ControllerDecision`, `ControllerState`,
`Demand`, `adaptive_effective_concurrency_core`, `slo_demand`,
`sojourn_limit`, etc.) from `concurrency_control.rs`. Conversely,
`concurrency_control.rs:23-27` imports `CapacityRegistry`, `QueueRuntime` and
`Registry` for the `ConcurrencyGovernor` task. This is a real bidirectional
module edge. It also mixes two responsibilities in one module: pure policy
calculations consumed by capacity, and the governor orchestration loop that
depends on capacity/queue/registry. Current behavior is controlled, but the
cycle makes feature-gated reasoning and isolated policy testing harder.

**Recommendation:** split the pure policy types/functions into a leaf module
(for example `concurrency_policy`) and keep the governor task in
`concurrency_control`. No new crate, trait or dynamic dispatch is needed; this
is a small structural move with no behavior change.

### 3. Advisory — `capacity` ↔ `invocation` module dependency cycle

`capacity.rs:39` imports `InvocationKind` from `invocation.rs`; `invocation.rs:9`
imports `CapacityRegistry`, `CompletionObservation`, `DispatchLease` and
`StartKind` from `capacity.rs`. This is a real bidirectional module edge between
two central authorities. It compiles and is currently controlled, but it makes
isolated reasoning and future extraction harder.

**Recommendation:** move the small shared metric enums (`InvocationKind`, and
optionally `StartKind`/`CompletionObservation`) to a neutral domain module or
define a capacity-facing enum that invocation maps into. Small refactor, no
behavior change.

## Withdrawn recommendation — provider settings lock is intentional

An earlier draft proposed copying `per_pod` and dropping `FunctionPods.settings`
before the view/pool updates in `ProviderState::refresh`. Root review rejected
it; on re-trace the lock is a publication serialization point, not an over-broad
critical section.

Exact order in `ProviderState::refresh` (`kubernetes_provider.rs:159-193`):

1. `pods.settings` guard acquired (`166-169`) and held to the end of `refresh`.
2. Identity recheck `is_current` takes the `functions` lock (`150-154`) while
   settings is held (`170`).
3. `view.lock().clone()` acquires and releases the view guard inside the
   expression (`173-180`); no view guard survives the statement.
4. `view.ready_backends(service)` (`182`) takes and releases the observer slice
   lock; no slice guard is retained.
5. `pool.update_backends` / `update_limits` (`188-191`) run while settings
   remains held.

The inner locks are sequential, not held together. The outer settings lock
deliberately serializes the `per_pod` write in `update_spec`
(`kubernetes_provider.rs:270-273`) with refresh's read-and-publish (`183-191`).
Dropping it after copying `per_pod` would let a refresh that read an older
`per_pod` publish after `update_spec` wrote a newer one, silently overwriting
newer limits. The lock must stay held across pool publication. No change
recommended; the earlier recommendation is withdrawn.

### 4. Unproven risk — catalog post-commit panic boundary

`CatalogCoordinator::submit` spawns `run_mutation` and maps a dropped sender to
`MutationError::Closed` (`catalog_coordinator.rs:276-283`). Post-commit effects
run at `419-434`, `449-455`, `466` and `481`. `mark_failed` covers save
uncertainty (`386-403`, `486-496`). A panic after the durable save but before
the sender completes could return `Closed` while the catalog is committed, and
derived pool/capacity state could lag until restart.

Root review found no concrete reachable panic/fault: capacity listeners already
catch panics (`capacity.rs:484-490`), and the invariant `expect`s on this path
are guarded. A generic `catch_unwind` is not demonstrably behavior-preserving
and could mask invariant violations. Keep this as an unproven risk to revisit
only if a concrete panic/fault is demonstrated; no generic panic boundary is
recommended.

### 5. Process/tooling gap — no selected architecture rules/fixtures yet

Feature and `cfg(test)` scope is explicit but manually maintained in
`lib.rs:47-117`; `xtask/src/lib.rs:3` validates module selection/build manifests,
not dependency directions. Existing scripts are contract/measurement checks, not
architecture checks. The root design
(`docs/superpowers/specs/2026-12-04-architecture-assurance-design.md`) and plan
(`docs/superpowers/plans/2026-12-04-architecture-assurance.md`) are in progress;
the candidate evaluator `tools/architecture` uses `archunit` with test sources
and diagnostics, separate from the product graph. What is still missing is the
selected rule set, positive/negative/analysis-gap fixtures, versioned entry
command and scoped exceptions.

**Recommendation:** select the minimum useful rules from the evaluated tool:
allowed `use crate::` directions, no production reachability of private K8s
modules, and normal-core exclusion of kube. Add intentional violation fixtures,
surface parser diagnostics, and state cfg(test)/feature/macro scope. Keep
complexity/coverage advisory and record only scoped exceptions (e.g., the
capacity↔invocation cycle until refactored). No Rust parser or new product
dependency is required.

## Planned scope gates (not architecture defects)

These are deliberate milestone boundaries, not evidence of a missing authority
or a dependency defect:

- Source-refresh/401 parity: the plan
  (`docs/superpowers/plans/2026-12-04-kubernetes-source-refresh.md`) exists but
  is not dispatched.
- Public provider/catalog/`AppState`/D23 integration: the private K8s provider
  modules are `cfg(test)`-only by design.
- D28 public enablement: implemented and validated, but the bootstrap module is
  not publicly exposed.

They gate provider/auth work; they do not indicate duplicated state.

## Test coverage boundaries

- Root-reported D28 final check: 1031 core tests, 0 failed, 1 ignored; fmt,
  Clippy, stable hashes, normal dependency tree and 262 SDK files pass.
- Coverage is broad locally but bounded: loopback HTTP/TLS and synthetic files,
  no real Kubernetes cluster/VM, no remote application execution.
- Private K8s modules are `cfg(test)` only; bootstrap/source refresh/public
  provider/catalog/D23 remain open. D28 is implemented but not public.
- Inline tests inflate module LOC (e.g., `invocation.rs`, `http_pool.rs`); LOC is
  not a reliable complexity signal here.
- No architecture-boundary tests, dependency-cycle checks, feature/`cfg(test)`
  leakage checks or coverage baselines are automated.

## Small refactors separate from behavior

1. Break the capacity↔invocation cycle by relocating shared metric enums.
2. Split the capacity↔concurrency_control cycle: move the pure policy
   types/functions to a leaf module and keep the governor task in
   `concurrency_control`.
3. Factor bootstrap parsing to a single byte snapshot (source-refresh task).
4. Optional cleanup: `FunctionPods.settings.per_pod` and
   `ManagedReplicaPool.State.per_pod` are two copies updated together; consider
   deriving one from the other or documenting the invariant. Not currently a
   defect because the update path is single and validated.
5. Add the minimal architecture checker with a violation fixture.

## Prioritized remaining debt

1. Bootstrap single-snapshot parsing and concurrent-rotation safety (gate
   before public bootstrap/source-refresh acceptance).
2. Architecture-boundary tooling and feature/`cfg(test)` enforcement.
3. Advisory cycles: capacity↔invocation and capacity↔concurrency_control.
4. Optional per-pod duplication cleanup; the catalog post-commit panic risk
   stays unproven and unfixed unless a concrete fault is demonstrated.

Source-refresh, public provider/catalog/D23 and D28 enablement are planned
scope gates tracked separately, not architecture debt.

No blanket claim is made that the whole architecture is verified. This review
covers the listed production paths only; CLI/protocol internals, Java parity,
real cluster behavior and public feature enablement are outside its evidence.
