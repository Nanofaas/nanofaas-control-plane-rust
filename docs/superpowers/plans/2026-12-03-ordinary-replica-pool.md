# Private ordinary Pod pool — next bounded M4 task

DeepSeek implements through the persistent authorized launcher at xhigh after
EndpointSlice review is complete. Codex reviews and verifies independently.
This private task is accepted after independent root verification; see the checkpoint below.

## Scope and evidence

Implement the ordinary Kubernetes Pod admission pool as a private cfg(test)
module. No provider/API/catalog integration, SDK edits, runtime execution
probes, physical-slot/quiesce framework, or new dependency. Reuse standard
ownership and locking; one authority for pool membership and counters.

Reference original ManagedReplicaPool at8a681ff4 and the six executed scenarios
in tools/java-oracles/ordinary-replica-pool. Read root integration notes14–15:
the existing outer function capacity does not replace per-Pod/global pool
counts during a partially failed configuration update. Physical HTTP attempts
retain their target lease until transport completion, even after a logical
callback. Integration of that ownership order remains a later gate.

## Required behavior

- Store ordered membership, readiness, round-robin cursor, positive per-Pod and
  global limits, closed state and in-flight counts. No tasks, timers, probes,
  event history or speculative generic backend interfaces.
- Acquire skips unready/draining/full Pods, respects both limits and advances
  the cursor after selection. No backend means no admission. The lease exposes
  the backend and its `/invoke` URL; ordinary readiness is immediate.
- Membership changes make removed Pods ineligible without releasing their
  active leases or resetting global counts. Re-adding the same address while
  its old leases remain must reuse their per-Pod accounting. Release empty
  removed entries when no lease can refer to them; no tombstone history.
- Readiness-only updates do not replace membership. Full membership update
  marks supplied addresses ready as Java does. Drain makes a Pod ineligible.
- `mark_dispatched` rechecks closed/readiness/draining and is successful only
  once per lease. A lease invalidated before sending must not issue HTTP.
  Logical function generation fencing remains outside this private pool and
  must be connected at the final send boundary during provider integration.
- Limit reduction never cancels or forgets existing leases. Further admission
  waits until both counts permit it. Validate invalid limits at the boundary;
  do not keep an unused timeout field merely to mirror Java's physical path.
- Release/Drop returns both counts exactly once. Closing the pool prevents
  new admission and unsent dispatch, while outstanding lease release remains
  safe. No ownership cycle between leases and pool; short locks, no external
  callbacks/I/O while holding them.

## Acceptance

Translate all six original oracle scenarios to Rust assertions and add tests
for cancellation via Drop, empty/removed slot cleanup under repeated membership
churn, re-add while old leases exist, readiness changes between acquire/send,
limit reduction during active leases, and simultaneous acquisition/release.
Use bounded concurrency tests with explicit synchronization rather than sleeps.
Inspect retained state: it may scale with current membership and outstanding
leases, never all historical addresses. Test invalid limits without mutation.

Run targeted tests, full isolated core, fmt/clippy locked/offline, unchanged
normal dependency tree and262 SDK hashes. No application execution on the
inference host. Publish exact counts and limitations; do not claim public
provider integration or physical dispatch/callback ownership from unit tests.
Root owns acceptance docs and commit/push.

## Acceptance checkpoint

Root67130 passed925 core tests/1 ignored, fmt/clippy, stable source hashes, unchanged dependency graph and262 SDK files. Fifteen pool tests include root-requested readiness/membership and owner-Drop corrections, reproduced red first, and root-strengthened churn across100 unique addresses. See ../../reviews/2026-12-03-ordinary-replica-pool.md. Public provider/dispatch/catalog/D23 integration remains open.
