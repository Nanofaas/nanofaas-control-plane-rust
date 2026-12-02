# M3 first usable async-queue delivery

D18 approved by the user after explanation: retry input-retain failure concludes with the preceding attempt's error. No new cap or minimum reader setting. Accepted entry: `77be4b8`; SDKs/Java read-only, all execution local. This executes queue-plan Tasks 3b3 and 4 together, not a further private foundation. DeepSeek implements with xhigh; Codex independently reviews and verifies. Ordinary architecture decisions remain delegated.

## Implementation boundaries

- Reuse the accepted engine, worker, pending store, production capacity, checked generation IDs and canonical-input accounting. Add `async-queue` with no default activation or runtime dependency. Do not implement sync-queue, providers or public runtime-config in this delivery. Preserve hot-switch engine behavior for the later sync/module integration.
- Register only per-function strategy in an async-only artifact. Recognize profile, async-enabled and initial-strategy settings from pinned Java, using the existing config/parser conventions and proven environment aliases. Capability, profile and strategy remain separate axes. Explicit DIRECT + async=true refuses fresh enqueue with 429, not 501 or direct dispatch. Explicit SYNC_QUEUE without its gateway is not a new startup dependency error.
- Connect both synchronous `:invoke` under FUNCTION_QUEUE and asynchronous `:enqueue` to the engine. Keep accepted core/no-feature direct behavior. Share attempt completion and physical transport code; avoid a second executor/store and extra task per queued ticket. One existing-style coordinator per admitted execution is acceptable, bounded by existing execution quotas; measure actual queue overhead later.
- Acquire queued input before publishing admission/retry. Open physical input before releasing the queued reference. Initial retain refusal: generic 500 INTERNAL_ERROR plus full admission rollback. Physical refusal: warm INPUT_CAPACITY_EXHAUSTED. Retry retain refusal: D18 preceding error, no stranded ticket/state. Retry queue refusal also concludes with preceding error. No ownership released while a real transport still holds it.
- Preserve key claim publication after successful queue admission, including work that settles before publication; on refusal abandon/reclaim the claim. Async admission creates no response waiter. Async unkeyed outcomes remain fully readable with the long TTL; keyless sync stays compact with sync TTL.
- Retire/delete/expiry/shutdown remove tickets and release ownership once. No engine callback under the invocation/catalog locks. Keep weak reverse edges; never drop final ExecutionOwnership under its own invocation mutex. Shutdown closes admission before disposal callbacks and retains worker ownership across cancelled close.
- Do not use a small arbitrary dispatch-grant channel cap that introduces new public refusals. If a channel is used, derive its bound from actual retained ownership and prove it cannot fill on a legal admission. One concrete option: synchronously acquire a physical input guard before sending each successful grant, retain it in the grant, and set channel capacity to the existing max-input-references. Every buffered grant then consumes a counted reference; failed physical preparation is completed without sending an unguarded message. Revalidate stale/terminal state before actual I/O. Alternative simpler designs must preserve the same invariants; no unbounded task/grant collection.
- Reuse accepted build-only OpenAPI composition. Translate the pinned async fragment, preserve default core 501, produce 202/429/500 overlay when compiled. Update exact-selection build guards only as the usable module is delivered, without enabling unavailable modules.

## Verification

Write meaningful failing tests before implementation. At least cover:

1. Real local HTTP enqueue 202, eventual full GET result, no waiter reservation, full unkeyed async archive and long TTL. Core enqueue remains 501; feature default FUNCTION_QUEUE routes sync invocation through queue.
2. Keyed fresh/live/settled replay always 202 for async (including error-status payload), same ID/no duplicate dispatch; gone 410, busy 409, quota/queue 429, disabled 501; no invented X-Execution-Id header on accepted response and no X-Timeout-Ms parsing for enqueue.
3. Reader cap1 initial queued rollback; cap2 physical refusal; callback-before-drain retry retain failure D18 preserves previous error; cap3/4 physical/queue ownership order and normal retry; no premature input/capacity release; repeated callback and stale grants.
4. Queue fairness, queueSize/global pending backstop 10000, delayed retry timing, waiter timeout/disconnect independence; capacity wake after drain and current configured/effective limits.
5. DELETE/re-register fences, accepted catalog transaction cancellation, terminal removal of pending retries, administrative expiry and shutdown join/drain. No strong ownership cycle or callback under outer lock.
6. Actual startup env aliases/canonical precedence, Java string/Boolean semantics, unknown/unavailable strategy errors, DIRECT+explicit async capability and unavailable sync-gateway cases.
7. Exact OpenAPI/feature selection for core, async, async+metadata; direct-regression fixtures may explicitly select DIRECT, but do not weaken status assertions or hide feature defaults in common server startup.

Run locked/offline workspace tests for core; focused queue/config/ownership/route tests and applicable existing regression suites with async; test async+metadata composition; Clippy all targets for core/async/async+metadata; fmt and immutable SDK hashes. Root additionally runs relevant local SDK/TLS/catalog/CLI probes and a bounded queue/drain diagnostic once code is reviewed. Preserve actual outputs and source hashes; no M2/M3 closure or full-port footprint claim.

## Evidence already available

Use existing source inventory and queue design/plan. Queued-input Java probe has 35 unchanged source files plus five stand-ins and a driver; no full Java HTTP/expiry proof. Source-traced initial-admission rollback differs from the component-only stranded record observation. Root independently reproduced the two failure cases and filed Java #293. Configuration expression/environment probes and original composer observations are already present; do not redo source discovery or download dependencies.
