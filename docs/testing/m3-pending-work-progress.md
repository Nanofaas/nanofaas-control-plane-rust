# M3 pending-work store

2026-12-02. **Accepted after independent Codex review; private and test-only.**
Baseline `ebd5fc1`. No engine, worker or public queue module is delivered here.

## Ownership and reservations

`PendingEntry<T>` pairs the existing scheduling ticket with an owned payload;
there is no Clone requirement on T. The store rejects duplicate ticket IDs in
all phases and refuses offers at its reservation cap. A rejected offer returns
the unchanged owned entry. Claim and commit retain both payload and reservation.
Remove accepts pending/claimed entries but refuses submitting ones; finish_submit
settles a committed dispatch whether its submission succeeded or failed. Both
return owned entries so callers can perform cleanup after releasing the engine
gate. Repeated settlement is harmless.

One phase enum per entry replaces separate claimed/submitting sets. A hash index
and BTreeMap preserve insertion order with O(log n) entry access/removal, without
tombstone history or allocation proportional to the configured cap. Pending
snapshots sort stably by sequence; equal-sequence work retains insertion order,
not the ticket ID tie-break used by a scheduling index. Snapshots borrow entries
and never clone payloads. Function-name counts aggregate across generations and
are pruned at zero. Codex removed the redundant global count: the authoritative
reservation total is the number of stored entries.

## Independent verification

DeepSeek wrote and executed tests against compiling stubs: **20 failed, 0 passed**.
After implementation, its 20 store tests and 304 library tests passed.

Codex reviewed ownership and transitions, clarified that finish_submit also runs
after failed dispatch, removed the redundant count, and added a replay of the
[executed Java observations](../../tools/java-oracles/pending-work-results.tsv).
All **16 legal-transition/construction observations match programmatically**,
including payload allocation identity, reserved counts and stable ordering.

Independent commands after those changes:

```sh
cargo test -p nanofaas-control-plane --lib pending_work --locked --offline
cargo test -p nanofaas-control-plane --lib --locked --offline
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo fmt --all -- --check
python3 -I scripts/check_contract_inventory.py --source ../nanofaas
```

Results: **21 store tests passed**, **305 library tests passed**, 0 failures,
1 pre-existing ignored TLS probe. Clippy, formatting and inventory passed; all
**262 SDK hashes unchanged**. [Verification hashes](m3-pending-work-verification.json).
No SDK/TLS/workspace runtime or footprint repeat for this cfg(test)-only increment.

## Native adaptations and integration limits

- The Java oracle compiles five unchanged pinned classes and an inert marker
  replacing InvocationTask only. It tests store bookkeeping and payload identity,
  not real invocation/lease behavior or the engine.
- Java finishSubmit on a claimed ticket before commit leaves a stale claimed set
  and reports pending=-1. This is the separately labeled seventeenth diagnostic
  row, outside the inspected engine protocol. Native finish_submit ignores that
  illegal transition. It is not included in the 16 matching observations or
  reported as a reachable production bug. The upstream report includes the
  isolated reproduction. [Java issue #290](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/290).
- There is no internal lock, callback, worker, timer, atomic gauge framework or
  persistence. The future engine serializes access; published outside-gate
  metrics/admission observations still need integration.
- Borrowed snapshots cannot survive mutation; future callers may copy ticket
  metadata or clone an Arc payload reference where needed, never deep-copy T.
- Returning ownership enables cleanup outside the gate; it does not enforce
  caller discipline. Dropping the store drops remaining payloads. Engine
  cancellation/shutdown must explicitly respect this boundary.
- The checked u128 insertion counter panics on exhaustion instead of wrapping;
  no recycling/order framework was introduced for this theoretical limit.
- No production API/configuration, feature, build guard, manifest, SDK or Java
  checkout was changed. Engine/switch, queued invocation ownership and queue
  routes remain later tasks. Existing limits remain per D15; disk backing remains
  a future option. No M2/M3 completion or full Java runtime parity claim.
