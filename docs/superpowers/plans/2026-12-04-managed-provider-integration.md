# Managed Kubernetes provider integration plan

**Goal:** Connect the existing Kubernetes provider to actual function lifecycle
and dispatch, then expose a usable optional module with local end-to-end tests.
**Architecture:** AppState composes the provider and existing mutation owner;
CatalogCoordinator owns accepted mutations through remote I/O and compensation.
Registry remains the sole spec/recovery/application-state authority. Invocation
owns each replica lease within the existing physical attempt lifetime.
**Tech stack:** Existing kube client, resource manager, observer, pool, catalog,
Tokio and HTTP transport. No new framework, crate or provider trait is needed.
**Spec:** ../../reviews/2026-12-04-managed-mutation-ordering-deepseek.md,
../../reviews/2026-12-04-public-provider-integration-map.md,
../../architecture/README.md and the approved D23 review.

Status: prepared by root; execution follows acceptance of removal-pending-state.
DeepSeek implements bounded tasks at xhigh; root independently reviews each.
This plan does not authorize OIDC or additional Fabric8 parity work.

## Global constraints

SDKs and sibling Java checkout unchanged; tests local, no VM. Core without the
provider keeps its current dependencies and behavior. No public completeness
claim until lifecycle, dispatch, recovery and shutdown work together. Use
existing protocol DTOs and deployment metadata; do not extend catalog schema.

Before adding an orchestration-to-provider edge, update the architecture
contract and exact checker rule/fixtures for that edge. Provider code must not
call registry, coordinator, invocation or AppState. Registry/catalog remain
provider-independent: coordinator translates provider results into their data.
Do not disable a whole source check or create a wrapper just to hide imports.

## Task 1 — owned managed lifecycle

Affected files: control-plane src/catalog_coordinator.rs, state.rs, registry.rs,
api.rs and the existing kubernetes_provider.rs; focused support tests. Keep
production optional-feature enablement for Task 3; task-specific test wiring
must be explicit and must not claim public support.

- [ ] Add failing local tests for the lifecycle ordering below, using the real
  concrete KubernetesProvider against existing loopback resource/watch fixtures.
  Avoid a fake generic provider trait or an imitation transaction implementation.
- [ ] Extend the existing coordinator with optional persistence for a composed
  managed provider. When installed, ALL writers of its clone/swap registry use
  this same owner. Provider-absent volatile core retains its direct path.
- [ ] REGISTER: validate duplicate/capacity before writes; provision, apply
  returned metadata, durable save, visible publication. A precommit save failure
  requires deprovision compensation; partial compensation retains an unavailable
  cleanup record. Do not lose that record if a second persistence attempt fails.
  Also handle ProvisionRollback with cleanup_failures returned by provision
  itself before any successful ProvisionResult: remote writes may already exist.
  Reuse provider metadata construction for the recovery handle; test actual
  create/fail/failed-cleanup requests rather than assuming every Err is clean.
- [ ] PATCH: commit changed spec before remote update, keep a minimal volatile
  pending-application flag on the existing record, clear on successful apply.
  An identical healthy PATCH stays local; identical pending PATCH reapplies.
- [ ] DELETE: hide and retire the generation before teardown. Attempt all
  resource deletions. Partial cleanup retains recovery and returns D23/409;
  a repeated DELETE resumes cleanup. Complete teardown precedes durable delete.
  A precommit save failure requires reconcile before restoring availability;
  failed reconcile keeps the record unavailable. CommitUncertain fails closed.
  Restoring availability after generation retirement allocates a fresh identity;
  never reinstall the retired id beside retained draining permits. Hold an old
  physical permit across failed-delete/reconcile and prove its later release
  cannot debit the restored generation; old attempts stay fenced.
- [ ] Accepted work outlives HTTP caller cancellation. No std mutex spans I/O.
  Shutdown closes mutation admission and joins accepted work before final
  provider shutdown. Share existing handles without ownership cycles; adapt
  concrete shutdown borrowing only as needed, with cancellation tests.
- [ ] Test mixed managed/EXTERNAL concurrent register, PATCH and DELETE while
  provider I/O is gated: no stale snapshot overwrite, lost generation or capacity.
  Test cancellation at remote-write/save boundaries and actual partial cleanup.
- [ ] Freeze after focused checks; root reviews source and runs core/catalog
  failure-injection tests. Do not enable the public feature yet.

## Task 2 — dispatch and startup recovery

Affected files: invocation.rs, state.rs, registry.rs, managed_replica_pool.rs
and narrowly required provider/shutdown wiring. Reuse existing HTTP pool.

Java dispatch oracle: `DispatcherRouter.dispatchExternal` returns a warm result
with status 503, error code `RUNTIME_HANDLER_SATURATED` and message
`No admissible managed replica` when the installed provider has no target.
`ManagedDeploymentCoordinator.acquireInvocationTarget` checks the active
generation at acquisition and wraps a reserved target to recheck at dispatch.
Exercise the no-endpoint and retired-generation cases with a backend request
counter, asserting the result and zero outbound requests.

- [ ] Acquire a managed replica lease for each physical attempt using the
  existing function generation. Resolve its endpoint through the existing
  transport; preserve timeout, retry, callback, queue and physical-count behavior.
  Release replica ownership before shared capacity wake-up. No per-request task.
- [ ] Test endpoint withdrawal, DELETE/re-register and late callback/transport
  completion: stale attempts cannot dispatch via replacement generation or
  release its capacity. Exercise both queue profiles in targeted checks.
- [ ] Reconcile startup recovery records against their exact backend, recorded
  replica target and object identifiers before availability. Persist the full
  updated catalog; failed functions stay hidden while healthy functions serve.
- [ ] Retry failed startup reconciles only while any remain, with owned shutdown
  and marker recheck under the mutation boundary. DELETE must fence a delayed
  retry. No periodic retry task on a clean start.
- [ ] Test real save/restart, recovery failure followed by success, and partial
  DELETE followed by restart. The marker is volatile: reconciliation may recreate
  resources, matching the accepted schema; no durable delete intent is promised.
- [ ] Freeze and root-review lifecycle/lease ownership and local runtime evidence.

## Task 3 — usable optional feature and release check

Affected files: Cargo manifests/lock as needed, lib.rs, config/startup wiring,
composition descriptors/tooling, architecture scripts/fixtures and documentation.

- [ ] Expose k8s-deployment-provider as an optional feature using already locked
  dependencies; do not add Kubernetes to the normal/build core graph.
- [ ] Wire documented ServiceAccount and supported kubeconfig source inputs to
  the accepted bootstrap/client. Unsupported authentication must fail explicitly;
  do not implement OIDC as a prerequisite. Document actual supported modes.
- [ ] Make capability admission reflect an installed provider. Real API tests
  must register, invoke through discovered backend, PATCH, query/scale replicas,
  DELETE, retry partial DELETE and restart. Include disabled-provider controls.
- [ ] Test actual binary with local Kubernetes/backend fixtures and both durable
  and in-memory modes, plus shutdown and readiness. No real-cluster claim.
- [ ] Run fmt/Clippy, core suite, enabled-provider suite, affected queue profiles,
  architecture positive/negative fixtures, composition validation and SDK checks.
  Report analysis limits, cfg/macro scope and unresolved references honestly.
- [ ] Measure enabled release artifact and local idle/load memory separately from
  core. Record environment/workload/limits; no arbitrary threshold or comparison
  to an unmatched Java build. Update roadmap and actual supported module status.

Task 3 acceptance is not completion of M4: container/containerd providers and
other module requirements remain in the full roadmap. Image-validation and
inventory behavior must also be tracked explicitly rather than assumed covered
by Kubernetes lifecycle tests.
