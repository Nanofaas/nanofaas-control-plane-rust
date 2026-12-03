# Private ordinary Pod pool — root review

Accepted after independent review and local verification: **925 core tests
passed,0 failed,1 ignored**, fmt/clippy clean, stable source hashes, unchanged
normal dependency tree and262 unchanged SDK files. This is a private cfg(test)
unit-ownership foundation, not a public provider or HTTP dispatch integration.

DeepSeek implemented the bounded task at xhigh through the existing persistent
launcher. One mutex protects ordered membership, readiness, round-robin cursor,
limits and global/per-Pod counters. Non-cloneable leases release both counts
once through explicit release or Drop. Admission skips unready, draining and
full Pods; dispatch rechecks readiness, drain, owner closure and prior dispatch.
Removed active addresses retain their counts; re-adding them reuses the same
slot. Limit reduction does not cancel or forget outstanding calls. Pool-owner
Drop closes admission while remaining leases can release safely.

The implementation has no I/O, timers, workers, probes, executor, timeout field,
physical-slot framework or new dependency. Membership order and duplicate
addresses follow the original Java input semantics; the watcher supplies a
sorted/deduplicated list separately. Empty removed entries are reclaimed on
release or membership updates. Slot-count tests establish retained logical
state, not process RSS or collection allocator capacity.

## Review corrections and evidence

Root identified that cleanup initially used the independently mutable
readiness set as membership. Clearing readiness, releasing the last lease and
restoring readiness then left a current Pod without a slot. DeepSeek reproduced
this and the missing pool-owner Drop fence before fixing them:13 focused tests
passed and2 failed; afterward all15 passed. Cleanup now checks the ordered
membership, with no second membership index. The owner has RAII closure.

The15 tests reproduce the [six original Java ownership scenarios](../../tools/java-oracles/ordinary-replica-pool/README.md)
and cover lease Drop, closure, invalid limits without mutation, readiness
changes before sending, removal/re-add, lowered limits and synchronized
concurrent admission/release. Root strengthened churn to50 generations with
100 distinct addresses, checking retention each generation and final release
of a removed active slot. Final root run67130 verified the complete snapshot;
[machine-readable receipt](../testing/m4-ordinary-replica-pool.json).

## Remaining integration

The pool has not been connected to real HTTP attempts, callbacks, generation
fences, the catalog, provider APIs or D23. Provider integration must keep a Pod
lease through physical transport completion, release it before the outer
function-capacity wake, and prevent an obsolete generation from sending.
Existing outer function capacity does not replace these pool counters during
partially failed updates. No public module completion or new footprint figure
is claimed.
