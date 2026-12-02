# Queue/scheduler design review — 2026-12-02

Status: the isolated index foundation is accepted after independent review and 191 passing
library tests. See [evidence](../testing/m3-index-progress.md). Corrections below were
applied to the subplan. Neither M2 nor M3 is complete. Remaining integration designs
require their own implementation and review.

## Evidence independently checked

- All 150 hashes in the proposed source inventory match Java commit
  `283e01a81fad40b05ff1f9a0b0586fcbf13e0205` using `git show <commit>:<path>`.
- The real Java indexes were executed locally on 18 cases. The seven source hashes,
  probe and output hashes match `tools/java-oracles/scheduling-index-provenance.json`.
  This is index evidence, not a running Java control plane or engine test.
- Accepted Rust entry point is `6407e4a`; the proposal originally inspected `7358420`.

## Required corrections and architectural rulings

1. This is a queue/scheduler **subplan**. Autoscaler and concurrency-control remain
   subsequent M3 deliverables, as the original roadmap requires. Internal scheduler
   switching precedes the runtime-config HTTP integration in M5. This sequences the
   full port; it does not waive final HTTP switching or runtime mutation coverage.
2. The proposed early Cargo features conflict with `build.rs`'s refusal of unfinished
   modules. The first index increment therefore uses a private `cfg(test)` module.
   No module feature, implementation allowlist or production binary changes yet.
   Real features are enabled with their integrated functionality, not isolated indexes.
3. Per-function grouping is by function **name**; shared-queue grouping is by
   **generation**. A future head blocks later tickets in the same index group. The
   engine's separate delayed-ticket store must not be confused with index behavior.
   Every successful per-function removal contributes to the batch of two, even a
   middle-ticket removal. Selection is pure; defer/advance do not rotate queues.
4. Unkeyed ASYNC executions retain full outcomes with the long TTL. Java
   `ExecutionRecord.readableAfterFinishing()` is `ASYNC || keyed`; Rust's current
   keyed-only terminal retention cannot be reused unchanged. Original invocation
   kind must survive retries and terminal publication.
5. Normal async admissions and replays return HTTP 202 even when the response
   envelope contains a function status such as 404 or 500. The async controller
   response builder has no explicit `X-Execution-Id` header. Reusing the sync
   response builder would require a deliberate audit of both status and headers.
6. Admission profile, ordering strategy and original invocation kind are independent.
   Sync-only's default async capability is false, but Java permits explicit enablement.
   Configuration coverage must include the two direct environment properties missing
   from the initial inventory: `nanofaas.admission.profile` and
   `nanofaas.invocation.async-enabled`. Core fallback availability is reviewed
   separately; do not activate queues merely because a property is present.
7. `InvocationEnqueueSupport.admitIfNew` publishes the idempotency claim **after**
   successful admission. A reserved claim is not a published binding. Failure abandons
   the admission. Correct the proposal's inverted publication pseudocode.
8. Reuse one generation identity type. A read behind `RwLock` is not lock-free;
   capacity integration must prove lock ordering against the existing invocation-to-
   registry edge. No lock across an await and no new gate/record/registry cycle.
9. Preserve queue metric contracts using the existing native exposition and adapt
   pinned OpenAPI overlays. No Java factory framework, extra crate or speculative
   public plugin layer is needed for two known strategies.

## Limits and follow-up

The four function-default settings remain pending the user's validation decision.
Outbound connection policy, aggregate memory budgets and a complete M2 footprint
remain open. The isolated index increment depends on none of them.

Queued-input admission and retry preparation failures need separate lifecycle tests
before engine integration. Source inspection shows `RetainedInputLease.retain()`
throws `IllegalStateException` at the limit, and initial admission abandons its claim;
`GlobalExceptionHandler` maps otherwise unhandled exceptions to HTTP 500
`INTERNAL_ERROR`. This is source-derived reasoning, not an executed full HTTP oracle.
Retry preparation resets the record before retaining the queued reader and is outside
`publishRetry`'s exception handler; its final behavior requires tracing the callers.
Do not silently map all these paths to the physical-open warm failure envelope.
