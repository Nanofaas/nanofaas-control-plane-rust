# M3 Task 3b2 — production capacity authority

2026-12-02. **Accepted after independent Codex review and local verification.**
DeepSeek implemented the [plan](../superpowers/plans/2026-12-02-production-capacity.md)
with effort `xhigh`, against baseline `d7492ee`. M3 remains open: the scheduler,
worker and queue routes are not yet integrated into the server.

## Behavior

One `CapacityRegistry` now supplies physical admission to the core and catalog
lifecycle. `InvocationInner.concurrency_by_generation` and `ConcurrencySlot`
are removed. The diagnostic map is derived from held active and draining leases,
after releasing the invocation mutex; it is not an atomic snapshot across all
resource classes or a second admission authority.

D17 preserves Java admission: the first direct attempt acquires by name, while
retries use the immutable logical admission identity and current configured/effective
capacity. A first physical lease may belong to a replacement generation without
rebinding the logical execution. A retired entry still holding physical work is
not resurrected by name; auto-creation applies when the name entry is absent.

Creating a standalone entry and acquiring its first lease use one mutex acquisition.
Unowned entries disappear after their last lease drains; registered idle entries
remain. Registration adopts an occupied standalone entry's identity and count,
then applies the registered limit. This internal cleanup follows Codex's edge
implementation choice under D17; it does not introduce a new admission cap.

Volatile mutations install/retire capacity under the registry commit mutex.
Durable mutations do so only after successful storage publication and before
publishing the candidate registry. Candidate identities may be replaced by an
adopted standalone identity; identities are not serialized, so no second save
is required. Failed or uncertain saves do not install candidate capacity.
Uncertain commits still fail closed. Restored AVAILABLE records get capacity
before binding listeners; hidden recovery records do not.

## Review and simplification

Codex removed both forwarding gate structs: `CapacityRegistry` implements the
existing `GenerationGate` directly. This removes a wrapper allocation in production
and the duplicate test adapter, while retaining the existing test seam.

Five independent tests were added. They cover retained-retired admission, actual
production admission with an old logical identity, catalog notification locks,
occupied standalone adoption during a cancelled durable-registration caller,
and PATCH/retry limits including preservation of throttling on timeout-only changes.
The existing fixture APIs were adapted without weakening drain assertions.

The notification test reproduced a defect in the draft: the catalog transaction
serialization mutex remained held during listener calls (`false,true` for
serial/registry lock availability). DeepSeek fixed it by releasing serialization
**after ordered pool/retirement effects, before notification**. The independent
rerun passed. This was an internal draft defect; production queue listeners are
not yet enabled, and no public Java/API deadlock is claimed.

DeepSeek added three tests: direct/retry fencing, repeated unowned cleanup and
failed/uncertain catalog-save isolation. The latter was strengthened in review
to check an already-held lease and its identity across both errors. Some agent
tests share files named `*_root_review.rs`; their authorship is distinguished here.

Lock order is registry -> capacity for commits, and invocation -> capacity for
retry observations. Capacity never takes registry/invocation locks. Acquisition
and lease release invoke no listener under those outer locks. Deferred catalog
listeners also run after the transaction serialization mutex is released.

## Evidence

Independent final-source verification:

- **768 workspace tests passed**, 0 failed, 3 pre-existing ignored; 60 result groups,
  including **418 library tests passed**, 1 ignored.
- Clippy all workspace targets with warnings denied, fmt, and contract inventory
  passed: 40 contract cases, 15 M2 scenarios, 72 configuration keys.
- Core rebuilt explicitly: HTTPS 3 cases, TLS deadline/socket-drain 2 cases,
  Rust SDK 3 cases, Python SDK 3 retry/callback/keyed cases without replay redispatch.
- CLI process tests 2; metadata/OpenAPI tests 4. Catalog process checks included
  16 acknowledged registrations surviving abrupt restart and failed-save isolation.
- SDK hashes checked after the probes: **262 checked, 0 changed, 0 missing**.

Root ran `cargo test --workspace --locked --offline`, workspace Clippy and fmt,
then the existing `check_https_local.py`, `check_pool_dispatch_deadlines_local.py`,
`check_sdk_rust_local.py`, `check_sdk_python_local.py`, `check_catalog_process_local.py`
and explicit CLI/metadata tests. Commands and source/log hashes are recorded in
[verification](m3-production-capacity-verification.json). Local logs use the
`.local/m3-production-capacity-root-*` prefix.

DeepSeek also reproduced the cleanup expectation against an isolated `d7492ee`
worktree: one compiling test failed with retained entry count 1 instead of 0.
The temporary worktree was removed after the run. Root preserved the actual tool
result in `.local/m3-production-capacity-agent-red.txt`. The other new API tests
are not presented as behavioral RED against an API that did not previously exist.

One agent full run had an intermittent `function_defaults` port-availability
assertion failure; its isolated rerun, subsequent agent run and final independent
workspace run passed. Port reuse is a hypothesis, **not an established cause**.
No speculative harness fix was applied.

No dependency, SDK or Java-source change, VM or remote application test was used.
No release footprint or full Java HTTP concurrency certification is claimed.
The production admission race test inspects the actual internal path before the
spawned LOCAL transport polls; it does not inject a race through the HTTP router.
Retry-lease callbacks remain empty until queue-engine integration. No new global
physical-dispatch cap was introduced; D15 is unchanged.
