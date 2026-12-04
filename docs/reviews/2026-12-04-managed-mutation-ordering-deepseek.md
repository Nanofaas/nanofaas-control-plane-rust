# Managed mutation ordering — design review

Date: 2026-12-04
Author: DeepSeek implementation analysis
Status: design reviewed with root corrections; not runtime acceptance.
The bounded removal-pending-state plan controls the first implementation slice.
Scope: register, PATCH, DELETE, restart and in-memory behavior for the public
Kubernetes provider. OIDC/Fabric8 internals and library-internal details are out
of scope.

## Baseline product contract

The ordering below is grounded in the Java baseline
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`:

- `platform/control-plane/.../registry/FunctionService.java`
  - register: lines 96–126
  - update: lines 135–172
  - remove: lines 229–263
  - rollback/removal recovery: lines 281–327, 353–368
- `platform/control-plane/.../registry/FunctionApplicationState.java`
  - volatile update/scale/unavailable markers: lines 28–130
- `platform/control-plane/.../registry/FunctionRegistry.java`
  - detach, durable save/publish, restore: lines 53–160
- `platform/control-plane/.../registry/FunctionCatalogRestorer.java`
  - startup reconcile/retry: lines 59–169
- `platform/control-plane/.../api/FunctionController.java` and
  `GlobalExceptionHandler.java`
  - 201/200/204/404 and 409 `FUNCTION_REMOVAL_PENDING` /
    `FUNCTION_APPLICATION_PENDING`

Current Rust owners and gaps:

- `crates/control-plane/src/catalog_coordinator.rs::run_mutation` owns the
  serialized durable transaction: candidate snapshot, `spawn_blocking` save,
  visible registry swap, capacity/pool post-commit effects.
- `crates/control-plane/src/state.rs` has a direct in-memory path when
  `experimental_in_memory` is true. It has no provider transaction.
- `crates/control-plane/src/registry.rs::RegisteredFunction` already owns the
  recovery entry and `unavailable` marker. There is no separate
  `FunctionApplicationState` map.
- `crates/control-plane/src/kubernetes_provider.rs` already owns
  provision/reconcile/update/deprovision/status/acquire/shutdown; it must be
  reused, not wrapped in a parallel provider implementation.
- `src/api.rs::capability_refusal` currently refuses every DEPLOYMENT. It must
  depend on an installed provider rather than being deleted.
- `src/invocation.rs::dispatch` currently returns 501 for DEPLOYMENT.

Java's registration listeners run before the durable `registry.put` and are
rolled back on failure. The accepted Rust coordinator intentionally applies
pool/capacity effects after durable and visible commit; this is an accepted
timing deviation and should not be presented as Java-identical. The managed
provider must preserve the observable product outcomes, not clone Java's
listener/state-map framework.

## Ordering table

Legend:
- **P** = provider network/resource I/O.
- **D** = durable catalog save/delete.
- **V** = visible registry/capacity/pool publication.
- **C** = compensation/recovery.

### Register (managed DEPLOYMENT)

| Step | Action | Ordering |
| --- | --- | --- |
| 1 | Validate/resolve request | outside coordinator |
| 2 | Coordinator admission/serial task | owned task |
| 3 | Registry snapshot: pending/duplicate/capacity checks | no provider I/O |
| 4 | Provider `provision(spec)` | P before D and V |
| 5 | Apply `ProvisionResult` to candidate: effective mode, endpoint, backend, degradation, deployment objects | candidate only |
| 6 | Save candidate catalog | D after P |
| 7 | Visible swap, capacity install, pool reference | V after D |
| 8 | Return 201 | after V |

Failure/cancellation:

- Build/watch failures before resource writes: no candidate publication; old
  durable/visible state intact. A provision failure is not automatically clean:
  ProvisionRollback with cleanup_failures means writes survived rollback before
  any successful ProvisionResult. Retain the recovery record and pending cleanup
  information in this path as well.
- Provider success, save `NotCommitted`: compensate with provider
  `deprovision`. Clean compensation leaves old state intact and returns a
  failure; partial compensation retains a recovery record and pending cleanup
  information. This is not a clean rollback.
- Save `CommitUncertain`: fail closed, no visible swap; restart reconciliation
  owns the uncertain durable state. Do not claim a clean rollback.
- Caller cancellation: the owned coordinator task continues through provider
  I/O, save and compensation. A cancelled registration must not leave
  untracked provider resources.

### PATCH (managed DEPLOYMENT)

| Step | Action | Ordering |
| --- | --- | --- |
| 1 | Coordinator serial task; registry snapshot | no provider I/O |
| 2 | Reject missing/pending function; reject while replica control lease held | before any change |
| 3 | Apply `FunctionUpdateRequest` to candidate | preserve generation/incarnation |
| 4 | If equal and no pending provider update: return existing | no D/P/V |
| 5 | Save updated durable spec | D before P |
| 6 | Visible swap | V after D |
| 7 | Provider `updateSpec(spec)` | P after D/V |
| 8 | Listener/post-commit effects; return 200 | after P |

Failure/cancellation:

- Save `NotCommitted`: old durable/visible state intact; provider was never
  called. This is the one mutation where a failed save has a clean remote
  outcome.
- Provider update failure after durable commit: no speculative rollback. The
  durable spec remains updated; the caller gets an error. An identical retry
  must reapply the provider update.
- Save `CommitUncertain`: fail closed; no visible swap; provider not called.
- Caller cancellation: owned task continues; provider update is not abandoned
  halfway by the caller.

Java tracks the pending update in `FunctionApplicationState` so an identical
retry reapplies it. The current Rust `RegisteredFunction` has no pending-update
marker. The correct minimal choice is one volatile pending flag inside the
existing record:

- Set it only after a committed new durable spec has been visibly published.
- Clear it only after the provider `updateSpec` succeeds.
- An identical retry reapplies the provider update only while the flag is set;
  a healthy identical PATCH with no pending provider work remains a success
  without a remote write.
- Do not serialize the flag and do not create a separate application-state map.

Rejected alternative: always invoking `provider.updateSpec` for every managed
PATCH. That would turn a healthy identical no-op PATCH into a new provider
failure while the provider is unavailable, changing the accepted Java outcome.

### DELETE (managed DEPLOYMENT)

| Step | Action | Ordering |
| --- | --- | --- |
| 1 | Coordinator serial task; find record | no provider I/O |
| 2 | Mark/detach public view; retain recovery entry | V-hidden before P |
| 3 | If not already retired: retire listeners/capacity/pool | before P |
| 4 | Provider `deprovision` (resources first, pool close) | P after retire |
| 5 | Save catalog without the record | D after P |
| 6 | Final visible removal; return 204 | V after D |

Partial deprovision:

1. Provider returns `PartialDeprovision` with remaining resource identifiers.
2. Restore the detached recovery entry as unavailable/pending-removal; it stays
   hidden, keeps no capacity/dispatch, and records bounded remaining resources.
3. Best-effort persist the recovery record when durable mode is active.
4. Return 409 `FUNCTION_REMOVAL_PENDING` naming the leftovers.
5. A later DELETE resumes at step 1: the record is detached, listeners are
   already retired, provider deprovision is retried, and only a completed
   teardown permits the durable delete.

Other failure after provider teardown:

- Save `NotCommitted`: do not claim a clean rollback. The provider resources were
  already torn down. Reconcile the exact persisted backend/spec/replica target;
  only a successful reconcile permits restoring availability and listeners.
- Reconcile failure: retain the recovery entry as unavailable with a bounded
  reason; do not make it dispatchable.
- Provider failure before teardown: restore the detached record and replay
  listeners; the durable snapshot was not changed.
- Save `CommitUncertain`: fail closed; restart reconciliation owns recovery.
- Caller cancellation: the owned task continues; a cancelled DELETE must not
  leave listeners retired or resources untracked without a recovery record.

Current Rust `Registry::remove` rejects `ManagedUnavailable` records and maps
that to 503. That does not satisfy D23. DELETE must be allowed to retry a
managed recovery record; register/PATCH/get/invoke must refuse it with the
appropriate pending code.

### Restart

Persistent mode with provider installed:

| Step | Action | Ordering |
| --- | --- | --- |
| 1 | Load durable catalog; keep every record as a recovery entry | before publication |
| 2 | Sort managed records by name | deterministic |
| 3 | Provider `reconcile(spec, desired replicas, deploymentObjects)` | P before availability |
| 4 | On success: update effective endpoint/metadata, mark available | candidate |
| 5 | On failure: retain the persisted record, mark unavailable with reason | no dispatch |
| 6 | Save/publish the reconciled recovery set; install capacity only for available records | D/V |
| 7 | Replay listeners for available records; mark restore gate ready | after D/V |
| 8 | Retry failed reconciles under the per-function operation lock, required for full provider acceptance | later |

Pending removal across restart is intentionally volatile. D23 preserves the
existing durable schema; no removal tombstone or recovery-kind field is added.
Java's `FunctionApplicationState` starts empty and startup reconstructs only
failed-reconcile markers, so a restart may reconcile and recreate resources that
a partially completed DELETE had removed. That is expected Java-compatible
semantics and must be tested explicitly, not treated as an incomplete D23
requiring a new persistence format. The durable recovery record remains the
trace; DELETE intent is not promised across restart and a later DELETE is not
silently auto-resumed by restart.

In-memory mode has no catalog load and starts empty, so there is no restart
reconciliation; its runtime managed lifecycle must still match persistent mode.

### In-memory mode

Do not route all volatile-core mutations through the bounded durable
coordinator merely for uniformity; that would add admission `Busy`/`Closed` and
task scheduling to working EXTERNAL/LOCAL paths.

A mixed path is not safe: a managed coordinator that clones the registry,
awaits provider I/O, then swaps the stale clone can overwrite a concurrent
direct EXTERNAL/LOCAL mutation and lose an update. All mutations sharing the
same registry snapshot must be serialized when the provider is installed, or
publication must be keyed and revalidated against the live registry. The
simpler ownership rule is preferred:

- In a new provider-enabled profile, route all registry mutations through the
  same concrete owned mutation owner, including EXTERNAL/LOCAL writes. This is
  required to make clone-then-swap safe; it does not change the provider-absent
  core profile.
- The existing durable `CatalogCoordinator` can be extended with optional
  persistence for the in-memory provider-enabled profile. Managed provider I/O
  uses the same ordering; EXTERNAL/LOCAL mutations use the same serialized
  owner without provider I/O.
- Provider-absent volatile core keeps its current direct synchronous mutation
  path and its existing behavior; do not add `Busy`/`Closed` admission or task
  scheduling merely for uniformity there.
- No second provider transaction implementation. No new global queue, cache or
  per-request background task.

Tradeoff: provider-enabled in-memory operations gain the coordinator's bounded
admission/serialization, while the provider-absent core remains unchanged. The
alternative keyed-publication design avoids global serialization but requires
revalidation and is more complex; it is not justified by the current slice.

## Failed-save and cancellation scoping

The current coordinator's `SaveFailed` guarantee ("old catalog and visible
registry intact") must be scoped honestly once provider I/O is part of the
mutation:

| Mutation | Save stage | Remote state | Honest outcome |
| --- | --- | --- | --- |
| Register | `NotCommitted` after provider success | resources may exist | deprovision compensation; partial => recovery/pending |
| PATCH | `NotCommitted` before provider update | untouched | clean old state |
| DELETE | `NotCommitted` after provider teardown | resources gone | reconcile before restoring availability; failure => unavailable recovery |
| Any | `CommitUncertain` | unknown/possibly durable | fail closed; restart reconciliation |

`CommitUncertain` must not report a rollback. Provider compensation/reconcile
must run in the owned task, outside std mutex guards. The coordinator's serial
lock may span provider awaits only as the existing single mutation owner; no
std mutex may be held across provider I/O or catalog save.

## Smallest first implementation slice

Recommended sequence, smallest first:

1. **Concrete registry pending state and error mapping.**
   - Extend `RegisteredFunction.unavailable` to distinguish restoration-pending
     from removal-pending, carrying bounded remaining resource identifiers for
     the latter. Keep the recovery entry in the existing record; do not add a
     `FunctionApplicationState`-style map.
   - Add `RegistryError` variants/mapping so:
     - register/update/get/dispatch refuse removal-pending with 409
       `FUNCTION_REMOVAL_PENDING`;
     - restoration-pending uses the existing 409
       `FUNCTION_APPLICATION_PENDING` path;
     - ordinary DELETE retains the recovery record; only the later owned
       cleanup transaction may detach/retry and finally remove it.
   - Add unit/API mapping tests for pending removal, retaining recovery data
     and ordinary removal refusal. End-to-end retry DELETE and provider-gated
     registration belong to the next slice, not this state foundation.
2. **Owned managed coordinator integration.**
   - Register: provider provision before save; compensate on save failure.
   - PATCH: save before provider update; no speculative rollback; a minimal
     volatile pending flag on the existing record makes only an identical
     retry reapply, while a healthy identical PATCH stays local.
   - DELETE: detach/retire before provider teardown; durable delete after
     teardown; partial => recovery/pending; failed save => reconcile.
   - In-memory managed mutations use the same owned coordinator path with
     persistence disabled; all writers in that provider-enabled profile share
     its serialization. Only the provider-absent volatile core stays direct.
   - Add loopback provider/API tests for cancellation and old-generation
     fencing.
3. **Restart reconciliation and public feature boundary.**
   - Reconcile managed recovery records before availability/capacity install.
   - Test the expected volatile-pending-removal restart semantics: the durable
     record remains, restart may reconcile/recreate resources, and delete intent
     is not promised across restart. Do not add a durable tombstone.
   - Add the optional feature/build isolation and dependency-profile checks.
   - Retain core build refusal when the provider is absent.

The first slice deliberately avoids provider I/O and coordinator refactoring;
it establishes the concrete registry authority and HTTP contract that the later
owned transaction must preserve.

## Explicit non-goals

- No OIDC or further Fabric8 compatibility work.
- No generic transaction framework, provider trait hierarchy or second catalog.
- No new queue/cache/background task for dispatch or leases.
- No claim that a failed save after remote write is a clean rollback.
- No claim that D23 pending removal survives restart; restart may reconcile and
  recreate partially removed resources, matching Java's volatile marker.
- No durable removal tombstone or schema extension in this scope.
