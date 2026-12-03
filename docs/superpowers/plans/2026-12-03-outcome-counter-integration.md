# Outcome Counter Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans task-by-task. DeepSeek is the user-authorized implementer; Codex owns review and final acceptance. Do not commit or push as implementer.

**Status:** Accepted; [root review](../../reviews/2026-12-03-outcome-counter-root-review.md).

**Goal:** Add the four scalar success/error/cold/warm counters with original active-conclusion semantics.

**Architecture:** Extend the existing capacity-generation cells and exporter. Carry a temporary completion observation outside the invocation lock; reuse existing completion ownership for exactly-once behavior.

**Tech Stack:** Rust standard library, existing Tokio runtime and Prometheus text exporter. No new dependency.

**Spec:** [Port design](../specs/2026-12-01-rust-port-design.md), [accepted preceding counters](../../reviews/2026-12-03-application-counter-root-review.md), and original Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

## Global constraints

- Start at native `808688966b151bad3b4b7903f7f41a8b2041f24a`; SDKs and Java read-only.
- All execution local, no VMs or tests on the inference host; DeepSeek effort xhigh.
- Metrics: `function_success_total`, `function_error_total`, `function_cold_start_total`, `function_warm_start_total`; existing `function` label only.
- Fixed four u64 cells, no historical map, per-execution metric flags/timestamps, new dependencies or default modules.
- Preserve scheduling, transport, input ownership, APIs and accepted D18 behavior.
- Timers, histogram/ADVANCED support, core path/workload observability, offload and other M3–M6 work remain required later.

## Source contract and review focus

`ExecutionCompletionHandler.completed` records success/error once for an active
conclusion. It records cold/warm unless both duration markers are `NO_ATTEMPT`.
`NOT_MEASURABLE` still counts cold/warm. Store `terminal` is a distinct event for
e2e/completion timers: do not instrument generic `publish_terminal` for these four
counters. Root independently inspected this facade and
`OutOfBandConclusions.handleAdministrativeExpiry/settleAndCount`.

Normal final success/error, including exhausted maxRetries or a retry unable to
fit before lifetime, preserves the final answer's cold/warm. Failed physical
input preparation is warm even without dispatch. Callback before dispatch is
also warm; callback before physical drain must count once despite later transport
completion. Duplicate/stale callbacks produce no observation.

Retry publication false/exception, profile/slot refusal, and administrative expiry
record error only, no cold/warm. Approved D18 native preparation failure also
records error only, consistent with its accepted retry-refusal-like conclusion;
Java remains stuck and emits no completion in that defective path. Do not invent
a queued reader on the existing direct path.

Queue-owned expiry/removal/rejection, admission cleanup, fresh publication
failure and shutdown do not acquire active-completion observations. Function
retirement must not increment a replacement. Offload hooks are deferred until
the actual module exists.

Completion observations are generation-fenced using the existing immutable
logical id. Check and increment atomically under the same capacity authority as
retry: no stale sample may land in a replacement. This enforces the intended
source generation fence; Java's separate check/lookup has a smaller race window
that native does not emulate. State this implementation detail explicitly.

## Files and steps

### Task 1 — fixed lifecycle cells and export

- [ ] Add targeted missing-counter/lifecycle tests and execute their failure.
- [ ] Extend `ApplicationCounters` in `crates/control-plane/src/capacity.rs` with four cells. Add one recorder taking function, generation and a small explicit completion disposition (success bool plus optional cold/warm is sufficient).
- [ ] Require active lifecycle-owned current generation; saturating increments. Preserve eager zero, idempotent update, removal, replacement zero and absent/unowned no-op semantics.
- [ ] Extend the existing family table in `management.rs`; all compiled profiles and all four compositions, escaping unchanged.
- [ ] Run focused lifecycle/export tests; record real statuses.

### Task 2 — active conclusion hooks

- [ ] Add meaningful tests for active/passive distinctions before hooks, run the failures.
- [ ] In `invocation.rs`, instrument successful terminal selection in `conclude_attempt`, `refuse_retry`, `conclude_retry_refusal`, and administrative `sweep_at`. Emit after releasing the invocation monitor.
- [ ] Reuse existing name copies/moved names. No per-dispatch copies. For sweep, prefer extending existing temporary notifications rather than a parallel vector if it stays readable; metric observations must also occur when there are no waiters.
- [ ] Preserve existing record.completed/removal authority for exactly-once; no new persistent flag. Avoid changing generic settlement or queue callouts.
- [ ] Verify normal warm/cold outcomes; final cold error after max retries; retry refused/thrown no-start; warm physical-input refusal; D18 no-start; callback before dispatch/drain; duplicate/stale callback; passive queue expiry; administrative expiry; replacement fencing.
- [ ] Where a native source-only/invariant path has no Java equivalent, document that scope rather than calling it parity. Use deterministic component tests for interleavings impractical via public HTTP.

### Task 3 — handoff and independent acceptance

- [ ] Focused library and HTTP tests for core, async, sync and combined; existing callback/retry/expiry/ownership regressions as appropriate.
- [ ] Run fmt and Clippy on changed compositions, preserving actual exit status (no success claims from a pipe).
- [ ] Write `docs/testing/m3-outcome-counter-progress.md`: event map, files, executed checks, limitations, root review still pending. No commit/push.
- [ ] Root reviews hooks/ownership and independent child-process assertions, executes the final stable-source feature/Clippy/SDK matrix and records acceptance. Only then commit/push.

The original exporter probe executes concrete Metrics but not event placement.
The 14-row retry observer probe does not wire concrete Metrics or terminal-store
observations. Do not claim those finite probes prove full Java HTTP behavior.
No speculative timer architecture belongs in this slice.
