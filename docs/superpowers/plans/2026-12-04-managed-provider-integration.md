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

Status: private managed lifecycle accepted. Physical dispatch and recovery integration are under review.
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

- [x] Add failing local tests for the lifecycle ordering below, using the real
  concrete KubernetesProvider against existing loopback resource/watch fixtures.
  Avoid a fake generic provider trait or an imitation transaction implementation.
- [x] Extend the existing coordinator with optional persistence for a composed
  managed provider. When installed, ALL writers of its clone/swap registry use
  this same owner. Provider-absent volatile core retains its direct path.
- [x] REGISTER: validate duplicate/capacity before writes; provision, apply
  returned metadata, durable save, visible publication. A precommit save failure
  requires deprovision compensation; partial compensation retains an unavailable
  cleanup record. Do not lose that record if a second persistence attempt fails.
  Also handle ProvisionRollback with cleanup_failures returned by provision
  itself before any successful ProvisionResult: remote writes may already exist.
  Reuse provider metadata construction for the recovery handle; test actual
  create/fail/failed-cleanup requests rather than assuming every Err is clean.
- [x] PATCH: commit changed spec before remote update, keep a minimal volatile
  pending-application flag on the existing record, clear on successful apply.
  An identical healthy PATCH stays local; identical pending PATCH reapplies.
- [x] DELETE: hide and retire the generation before teardown. Attempt all
  resource deletions. Partial cleanup retains recovery and returns D23/409;
  a repeated DELETE resumes cleanup. Complete teardown precedes durable delete.
  A precommit save failure requires reconcile before restoring availability;
  failed reconcile keeps the record unavailable. CommitUncertain fails closed.
  Restoring availability after generation retirement allocates a fresh identity;
  never reinstall the retired id beside retained draining permits. Hold an old
  physical permit across failed-delete/reconcile and prove its later release
  cannot debit the restored generation; old attempts stay fenced.
- [x] Accepted work outlives HTTP caller cancellation. No std mutex spans I/O.
  Shutdown closes mutation admission and joins accepted work before final
  provider shutdown. Share existing handles without ownership cycles; adapt
  concrete shutdown borrowing only as needed, with cancellation tests.
- [x] Test mixed managed/EXTERNAL concurrent register, PATCH and DELETE while
  provider I/O is gated: no stale snapshot overwrite, lost generation or capacity.
  Test cancellation at remote-write/save boundaries and actual partial cleanup.
- [x] Freeze after focused checks; root reviews source and runs core/catalog
  failure-injection tests. Do not enable the public feature yet.

### Task 1 acceptance

Local workspace core run: 1263 passed, zero failed, three ignored. Architecture
source and dependency checks passed for the private build. The mixed-transaction
test gates Kubernetes I/O while EXTERNAL mutations queue. Fault injection covers
failed compensation and hidden rollback recovery. Feature-enabled production
startup, SDK execution against that binary and footprint remain Task 3 work.

- `api_partial_delete_blocks_patch_and_invocation_until_delete_retry` registers
  via the private application-state constructor, drives DELETE/PATCH/invoke
  through the Axum router, checks the exact remaining resource and verifies
  both teardown request sequences on loopback.
- `catalog_size_refusal_compensates_provisioned_resources` exercises a real
  bounded catalog after successful provisioning and checks remote cleanup.
  It also keeps the provider alive while application shutdown closes its watch.
- `api_patch_replays_failed_application_once` drives three identical router
  requests in memory, checks the committed timeout after each response, and
  counts upstream PATCH requests (one, two, two).
- `delete_of_restored_foreign_backend_never_calls_kubernetes` starts with a
  containerd-owned durable record and an installed Kubernetes provider. DELETE
  preserves the catalog bytes and generates zero Kubernetes requests.
- `restoration_rebuilds_public_metadata_and_charges_the_restored_record`
  verifies the registry's response, byte charge and fresh identity after a
  detached recovery record changes.
- `failed_delete_save_reconciles_with_fresh_generation_and_fences_old_permit`
  injects a precommit storage failure after teardown, observes successful
  reconcile and a new active generation, holds a replacement permit while
  releasing the old one and checks counters on each generation.
- `managed_patch_commits_durable_spec_before_failed_remote_apply` and
  `managed_patch_precommit_failure_does_not_touch_provider` check both sides
  of the durable publication boundary against actual Kubernetes requests.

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

Private startup verification: `startup_reconciles_saved_replica_target_and_retains_failed_sibling`
loads two durable records before capacity installation. It observes a Deployment
create with the recorded target of three replicas, verifies the healthy function's
saved timeout, and verifies that the record with mismatched resource identifiers
stays hidden and persisted. `timed_restore_retry_recovers_survivor_without_recreating_deleted_function`
then exercises the timer independently: two functions fail their first
reconcile, one is deleted before expiry, and the survivor alone is retried
and published to disk. The timer submits through the existing bounded
mutation owner and rechecks the saved generation and availability there.
Private wiring uses the Java default of 30 seconds; public interval parsing
belongs to the enabled-feature configuration.

`router_invokes_discovered_replica_over_http` installs the provider privately,
then uses the real API router to register, invoke and delete. One saturated
replica yields 503 and zero backend requests. Releasing it allows exactly one
POST to the discovered runtime path. The provider resolves the Pod address on
the NanoFaaS runtime port 8080. Holding the only HTTP connection then retiring
the generation before remote teardown completes produces the pre-send refusal
without a second backend request. The test selects the shared sync queue when
that feature is enabled. `queued_callback_holds_replica_until_backend_response`
checks the async queue separately: an actual callback makes its output readable
while the backend still holds the HTTP response, and the per-pod reservation
becomes available only after that response.

`withdrawn_endpoint_rejects_reserved_invocation_after_http_pool_wait` delivers
an EndpointSlice deletion while an invocation waits for the only HTTP connection.
The provider reports zero reachable replicas before the test releases that
connection. The router returns 503, the registered function remains visible,
and the backend observes zero requests. The local default-profile test passed.
Feature-enabled binary startup is a separate Task 3 check.

`restart_after_partial_delete_reconciles_the_saved_registration` exercises a
real catalog write and state restart. The first DELETE removes the Deployment
but fails to remove the Service. The function is hidden until shutdown, and the
catalog retains the registration. Startup recreates exactly the missing
Deployment and makes the function visible again.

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

### Replica API integration evidence

The Java CLI calls GET and PUT on `/v1/functions/{name}/replicas` in
`clients/cli/.../http/ControlPlaneClient.java`. The direct-dispatch experiment
uses both operations in `docs/experiments/p1-direct-dispatch-2026-11-05/native-smoke.py`.
The corresponding Rust router test is reproducible with
`cargo test --locked -p nanofaas-control-plane --lib router_invokes_discovered_replica_over_http`.
It injects the provider and uses a durable catalog. It reads a live replica
count, exercises precommit failure, provider failure, successful retry and
already-applied retry, then invokes a discovered endpoint and deletes the function.
The binary and release checks above are separate acceptance items.

The first local feature-enabled binary check passed both targeted subprocess
tests. The lifecycle test supplies a static bearer token through a loopback
kubeconfig, verifies the provider namespace override, registers a function,
invokes a discovered endpoint, patches the pod environment, queries and
scales replicas, restarts the persistent profile, then exercises a 403 from
the Service DELETE followed by a successful manual retry. It also runs the
lifecycle in volatile mode. A separate process rejects the selected unusable
kubeconfig before binding either port. Re-run after the feature wiring is frozen:

```bash
cargo test --locked --no-default-features --features k8s-deployment-provider \
  -p nanofaas-control-plane --test catalog_restart binary_
```

The [core release baseline](../../testing/m4-core-release-baseline.md) reports
7,550,040 executable bytes and a 5,910,528-byte peak RSS in the short local test.
The provider-enabled release footprint remains open.

Two local SDK probes passed against the debug binary with
`k8s-deployment-provider` compiled and a loopback kubeconfig. They run EXTERNAL
functions to exercise SDK wire compatibility. Rust passed handler HTTP statuses
200, 404 and 500. Python passed the same statuses with a retry, an attempt-2
callback, and a keyed replay with no extra physical dispatch. The probe scripts
are `scripts/check_sdk_rust_local.py` and `scripts/check_sdk_python_local.py`
(the latter with `--callbacks --retries --idempotency`). This was an
incremental-build snapshot with binary SHA-256
`f892871e50eeb14b0027ba1c235c2084dcfd3c2a8e7790a24d58a8dcfdae04c2`.

The Kubernetes OpenAPI fragment is composed only with the provider feature.
The Java `ReplicaResponse` record names the function field `function` in the
PUT response, whereas `ReplicaStatusResponse` uses `name` in the GET response.
The feature-enabled process test checks both wire shapes, and
`openapi_routes` checks the compiled document against the actual routes.

The combined `k8s-deployment-provider,async-queue,sync-queue` build passed
all 20 `managed_lifecycle` tests in parallel. The sync queue takes the actual
HTTP dispatch path in the router tests. The async queue test verifies that
a callback publishes the result while the physical request still owns the
replica lease. The EndpointSlice withdrawal and queued callback fixtures use
different loopback addresses on the runtime's fixed port 8080.

The packaging suite passed 41 `xtask` tests, including the selected-feature
artifact checks and clean-worktree provenance. Build the Kubernetes-specific
distribution from the accepted commit in a clean worktree:

```bash
CARGO_NET_OFFLINE=true cargo run --locked --offline -p xtask -- build \
  --modules k8s-deployment-provider --profile release --output artifacts/m4-kubernetes-release
```

Compare the manifest SHA-256 with the binary and confirm that the requested and
effective module lists both contain exactly `k8s-deployment-provider`. Use the
binary at that output path as `NANOFAAS_MEASURE_K8S_BINARY` for the process test
and measurement command above.

The core regression after the provider integration and DELETE fix passed
1,270 tests with zero failures and three existing ignored tests across 71
test binaries and doc-test suites. It ran at `c67e308` with
`cargo test --locked --offline --workspace --no-default-features --jobs 2`
on the local host. The dedicated provider tests and distribution measurements
cover the enabled build separately.
