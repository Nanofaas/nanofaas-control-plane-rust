# D15: optional global physical dispatch limit — deferred by user

Status: **not approved for implementation; retain existing limits**, explicitly
selected by the user on 2026-12-02 after clarification. No runtime change or new
flag is authorized by this proposal. The proposal below is retained as decision
history, not an implementation plan.
This is a small additional capacity control, not the complete edge profile or
an aggregate memory guarantee. Existing compatibility defaults and SDKs remain
unchanged.

## Evidence and approaches

The [callback/metadata diagnostic](../testing/callback-metadata-diagnostic.md)
keeps 32 physical transports alive with a logical execution limit of four:
callbacks settle the logical execution before transport drain. It observes
16 MiB of metadata with only 2,102 canonical input bytes charged. Separately,
[retry failures](../testing/retry-retention-diagnostic.md) retain large error
messages outside the input quota.

1. Lower existing logical/byte quotas only. No additional code, but the executed
   callback scenario shows why logical capacity alone does not bound physical
   transports. Per-function concurrency and per-destination pool caps also do
   not express a global physical limit.
2. Proposed (not selected): add an opt-in global dispatch-slot cap using the existing
   `concurrency_by_generation` accounting and `ConcurrencySlot` ownership.
   No new allocator, semaphore framework or detached worker is required.
3. A shared byte-credit system for all source/encoded/delivered data is more
   precise but materially more complex, particularly for callbacks, retained
   outcomes and response serialization. Defer that choice until the measured
   edge profile shows whether it is needed; do not claim this count cap replaces
   all remaining memory work.

## Proposed behavior

- Add a strict positive Rust-only `--max-physical-dispatches N` setting. Omission
  means disabled, preserving current compat behavior. No environment alias or
  automatic default change. The future edge recipe can select an initial small
  value (four is a test point, not an approved universal default).
- Count every reserved direct-dispatch concurrency slot, across functions and
  generations. This includes LOCAL dispatch, outbound acquisition waiters and
  attempts whose callback already settled the execution. A slot ends only when
  the attempt actually releases its existing `ConcurrencySlot`.
- Apply both per-function and optional global checks under the existing
  invocation lock. Removed/recreated function generations still count until
  their old attempts drain. New capacity requires no eager allocation.
- For a **new invocation**, global saturation follows the existing direct
  concurrency refusal: **HTTP 429 with an empty body**, before dispatch and
  without adding a Retry-After header. Admission ownership and any pending
  idempotency claim must roll back exactly as for per-function saturation.
- For a **retry**, a failed slot acquisition follows the existing retry refusal:
  conclude with the prior failed answer and clear cold-start metadata. Do not
  invent a new error, silently cancel an already-running attempt or start
  another upstream request.
- Replays of an already-completed idempotency key do not need a dispatch slot.
  Existing waiter/key limits still apply. Already accepted attempts continue.
- Add one diagnostic aggregate slot gauge if needed to verify the cap; name and
  help text must distinguish reserved dispatch slots from current-map HTTP
  connections. Reuse existing accounting rather than adding a second counter.

This adds an explicit saturation condition only when selected. That public
behavior was the decision requested. The user chose to keep existing limits;
edge profile values and full memory acceptance remain separate work.

## Checks that would be needed if reconsidered

Use existing fixtures and the local callback workload: four held transports
remain charged after callbacks; the next new invocation is refused without an
upstream request; releasing transport restores admission. Cover multiple
functions and delete/recreate generations, queued pool acquisitions, retry
refusal with original error/headers, keyed replay at saturation and rollback of
new keyed claims. The omitted setting must preserve the existing suite. Reject
zero/malformed input and document the new opt-in flag and dump field.

All tests remain local, SDKs and Java remain read-only. Complete the independent
code review, workspace checks and unchanged SDK probes before acceptance.
