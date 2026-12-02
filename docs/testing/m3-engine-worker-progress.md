# M3 Task 3a3 — Owned scheduler worker

2026-12-02. **Accepted after independent review; private and test-only.**
Runtime foundation: `a09cd0f`. No queue feature, production wiring, public route,
configuration key, Cargo dependency or SDK change is delivered here. M2/M3 remain
open. D16 retains hot switching; Task 3a4 is next.

## Ownership and shutdown

One caller-owned `SchedulerWorker` holds a Tokio `JoinHandle` and keeps the engine
alive. The engine owns wake/single-worker control, never the handle. A running
guard is created before spawn and releases single-worker ownership when the task
future actually drops, including spawn failure and abort before its first poll.

`close` cancels **its own task** with `JoinHandle::abort` and awaits the handle
through a mutable borrow. Cancellation occurs at an await/yield boundary, after
the synchronous pass has settled its claims; it does not interrupt a synchronous
callout. The handle is cleared only after join, so cancelling a close future keeps
ownership and a later close still awaits that run. Requested cancellation is a
normal close result; other join failures remain errors.

There is no shared stop flag between runs. Closing or dropping an old owner cannot
stop its replacement, even if the old task ended after a cancelled close and its
completed handle is still retained. Drop requests cancellation but does not
certify a join. An explicitly retained closed owner still keeps its engine alive;
dropping it releases that ownership.

Plain close preserves queued work for restart. Dispose permanently rejects work,
removes pending/claimed entries and wakes the loop before invoking removal
callbacks. Dispose alone does not join. Already submitted transport ownership is
outside this worker and must be drained by the eventual application composition.

## Wake, timers and failure handling

The loop observes a wake sequence before each pass. Before parking it enables a
`Notified` future and rechecks the sequence, covering signals between the pass and
registration. Accepted enqueue and capacity signals wake outside the engine gate.
No mutex is held across an await.

A failed pass resets the observed sequence **after** its cleanup and registers a
fresh notification. Its own signals cannot skip error backoff; later signals may
interrupt the 50 ms wait. Productive passes and changed-sequence paths yield to
Tokio. Empty/blocked safety bounds remain 500/50 ms, shortened by due work or queue
deadlines. A timer expiry clears blocked generations even without a signal.

Capacity wake integration is exercised through test-owned Weak references. No
production capacity listener is installed yet; composition must define its lifetime
without duplicate registrations or ownership cycles. The pass counter is explicitly
`cfg(test)` instrumentation.

## Review evidence

DeepSeek first ran compiling stubs: **0 passed / 17 failed**, then implemented the
worker and obtained 17 passing worker tests. Codex added eight independent tests:
**3 passed / 5 failed**. Four failures showed stale owners stopping replacement
runs; one showed four immediate acquisition errors instead of one before backoff.

Codex removed shared stop state, used cancellation of the owned handle, and fixed
the backoff observation boundary. The original cancellation test now polls close
first deterministically. All **25 worker tests**, including all eight independent
checks, pass. Spawn-without-runtime cleanup, abort-before-first-poll, cancelled
join retry and payload/engine destruction are verified.

Final independent checks: **718 workspace tests passed, zero failed, three
pre-existing ignored**, including **373 library tests**. Clippy, formatting and
inventory checks pass (40 contracts / 15 scenarios / 72 configuration keys).
All **262 SDK file hashes are unchanged**. Commands and artifact/log hashes are
recorded in [the verification record](m3-engine-worker-verification.json).

Two earlier runs hit 10-second management-readiness timeouts in different
`catalog_restart` cases: `unavailable_managed_record_survives_unrelated_save_and_cannot_dispatch`
and `registry_environment_selects_the_default_catalog_path`. Both subsequently
passed in the 10-test catalog suite and final full workspace. Their cause remains
unconfirmed. The test process helper now preserves bounded stderr/status on panic;
no production fix or elimination of this intermittent failure is claimed.

```bash
cargo test -p nanofaas-control-plane --lib --locked --offline scheduler_worker
cargo test --workspace --locked --offline
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo fmt --all -- --check
python3 -I scripts/check_contract_inventory.py --source ../nanofaas
```

Hot switching/epochs/rebuild remain Task 3a4; invocation ownership and runtime
integration remain Task 3b. No repeated SDK process probes, TLS-specific probes,
footprint measurement or full shutdown certification follows from this increment.
