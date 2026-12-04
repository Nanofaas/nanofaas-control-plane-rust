# Public provider integration: current gaps and ownership

Inspected on 2026-12-04 after the product-scope correction. This is a source
review and next-task input, not acceptance of a public Kubernetes build.

## Existing components and concrete gaps

| Boundary | Current code | Integration required |
| --- | --- | --- |
| HTTP registration | `src/api.rs` calls `resolve::capability_refusal`, which refuses every DEPLOYMENT spec | Refusal must depend on an actually installed provider; never enable registration by merely deleting this guard |
| Durable mutations | `src/catalog_coordinator.rs::run_mutation` owns bounded tasks, serialization, save and visible commit | Provider I/O must join this owned transaction; caller cancellation must not strand resources or skip cleanup |
| In-memory mode | `src/state.rs` performs mutations directly without the durable coordinator | Both modes need the same managed lifecycle semantics; do not duplicate a second provider transaction implementation |
| Restart | `src/registry.rs::availability` hides restored DEPLOYMENT records; state installs capacity only for available records | Reconcile managed recovery records before making them dispatchable; retain records when recovery cannot establish availability |
| Dispatch | `src/invocation.rs::dispatch` returns 501 for DEPLOYMENT | Acquire a managed replica lease under the existing generation/physical-attempt lifecycle, select its endpoint and reuse HTTP transport |
| Kubernetes operations | `src/kubernetes_provider.rs` already composes resource manager, observer and pool | Reuse provision/reconcile/update/deprovision/status/acquire/shutdown; do not build a parallel provider implementation |
| Build boundary | Kubernetes modules are cfg(test), dependencies dev-only | Introduce the optional module with normal/build core graph isolation and explicit composition checks |

All paths above are relative to `crates/control-plane`. The module's public
feature must not be presented as complete while registration can succeed but
invocation, cleanup or restart cannot.

## Transaction and resource invariants

Keep CatalogCoordinator's existing serialized mutation ownership. A registry
snapshot is not a second catalog authority. Network and disk I/O must run
outside std mutex guards. The owned task must finish or leave an explicit
recoverable record even when the HTTP caller disappears.

Before implementation, map provider-write, durable-save and visible-publication
ordering for register, PATCH and DELETE against the existing Java product
contract and accepted catalog behavior. In particular, remote write success
followed by disk-save failure cannot be described as a clean rollback without
successful compensation. Do not invent a generic transaction framework.

D23 requires partial DELETE to retain cleanup information, refuse invocation
and mutation with FUNCTION_REMOVAL_PENDING/409, attempt all removals, and allow
a later DELETE to complete. Its existing review records restart limitations;
do not assume the transient pending marker is persisted. Reuse the current
recovery record and validate restart explicitly.

A replica lease and the global/function physical permit represent different
resources. Attach the lease to the existing attempt owner, release it before
capacity wake-up, and fence it against function removal/re-registration and
endpoint withdrawal. A callback result must not prematurely free physical work.
No extra queue, cache or per-request background task is justified here.

## Next bounded assignment

After the current exec increment is frozen, DeepSeek should produce the exact
managed mutation ordering table and proposed minimal code changes across the
files above, including the in-memory path. Root reviews this before behavioral
changes. This targeted design step resolves an actual dependency of public
provider integration; it must not expand into OIDC or Fabric8 internals.

The subsequent implementation slice must demonstrate through local API tests:
registration and invocation via discovered backend, PATCH, complete DELETE,
partial DELETE followed by retry, restart reconciliation, caller cancellation,
and old-generation fencing. Use existing loopback Kubernetes/backend fixtures;
no VM or actual cluster is required, and no real-cluster claim follows.

Retain core build refusal when the optional provider is absent. Run existing
catalog failure-injection tests and SDK contracts alongside the new path.
Measure the enabled artifact separately from the core; passing correctness
checks does not establish its edge footprint. Architecture rules must cover
both feature profiles, with deliberate dependency violations.

## Independently checked restart ordering

Baseline FunctionCatalogRestorer.run sorts recovery records, reconciles each
managed record against its exact backend, desired replicas and deployment
identifiers, and retains per-function failures as hidden recovery records.
replaceAllAfterRestore saves the full replacement catalog before publication;
listener failures or that final save failure prevent readiness. Successful
functions become available without waiting for failed functions to recover.

Only failed startup reconciles start retry scheduling, and retries stop once
none remain. Each retry rechecks its restore-pending marker under the operation
lock, so DELETE or a partial-removal state must prevent stale restoration.
These are requirements for the upcoming integration, not implemented Rust
behavior established by the current private tests.

The removal marker is volatile. On restart, reconciliation may recreate
resources already deleted by an interrupted/partial DELETE. Preserving Java's
recovery semantics therefore does not mean persisting delete intent or
resuming DELETE automatically. A durable tombstone would be a separate schema
and compatibility decision, not an incidental implementation improvement.

## Root review rulings on DeepSeek's ordering proposal

The initial ordering report is not accepted unchanged. Three concrete issues
must be corrected before implementing the coordinator:

1. **Mixed writers can lose updates.** A managed transaction clones the whole
   registry under its async serialization lock, awaits provider I/O, then swaps
   the candidate. A direct volatile EXTERNAL/LOCAL mutation does not hold that
   async lock and can be overwritten by the later swap. In a provider-enabled
   profile, all writers sharing that snapshot must use the same transaction
   owner. Preserve the existing direct volatile path when no provider is
   installed. An alternative keyed-commit design needs revalidation and is not
   justified for this increment. Regression schedule: hold managed provisioning,
   submit a different EXTERNAL registration, release provisioning, and verify
   both records, generations and capacity survive; include PATCH/DELETE cases.
2. **Always applying identical PATCH is not equivalent.** It introduces remote
   writes and failure responses when a healthy no-op previously succeeded.
   Store only a pending-application marker in the existing record. Set it for
   a committed update before provider application, clear on success, and reapply
   identical PATCH only while pending. Test successful no-op with the provider
   unavailable, and identical retry following a failed provider update.
3. **A durable removal tombstone is out of this scope.** The approved D23 review
   explicitly introduces no persistence schema. Restart reconciliation of the
   existing recovery record, including possible resource recreation, is the
   behavior to preserve and test. Do not describe a new persistent marker as
   necessary to complete the agreed D23 behavior.

These are source/design findings, not failures reproduced in the current core:
managed transaction integration has not yet been implemented. The bounded
removal-state assignment proceeds; no new public feature is accepted here.
