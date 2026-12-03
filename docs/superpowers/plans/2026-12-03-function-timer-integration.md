# Function timers, profiles and observation snapshots

Status: implementation accepted after independent root verification; release footprint checkpoint pending.
D20 is explicitly approved: accumulate timer sums in u128. No further approval
is needed for that decision or restoring the original ADVANCED profile.

**Goal:** Integrate original application timers, profile filtering and scheduler
switch duration with existing lifecycle/ownership; provide scalar observation
snapshots for the forthcoming governor. No separate timer authority for load
control, no new dependency/default module and no SDK/Java changes.

Java baseline: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Read the accepted
counter/lifecycle reviews, original-source timer oracles and root rulings. The
old agent analysis proposes u64 saturation and a guessed monotonic max ring;
those parts were rejected and must not be copied.

## Required exported behavior

- BASIC: registered function latency and end-to-end summaries, each count/sum/max;
  queue builds additionally have the eagerly registered scheduler switch timer.
- ADVANCED and SOAK: histogram form of those timers plus init duration, queue wait
  and six completion series (sync/async × success/error/timeout). Scheduler switch
  is also a histogram. Each histogram has 68 finite bounds and +Inf=count.
- Preserve source names, including `function_latency_ms_seconds`,
  `function_e2e_latency_ms_seconds`, `function_init_duration_ms_seconds`,
  `function_queue_wait_ms_seconds`, `function_completion_latency_ms_seconds`,
  and `scheduler_switch_duration_seconds`, their suffixes/types/tags.
- Copy the source-derived finite bucket labels exactly (minimum `0.001`, maximum
  `30.0`); do not regenerate label spelling with arbitrary float formatting.
- Emit the original gauge `nanofaas_metrics_profile{profile="basic|advanced|soak"}`
  with value 1 (the actual export drops the builder's `_info` suffix).
- ADVANCED has the same source filter as SOAK for the existing advanced-only
  workload/sync/control families; BASIC filtering remains intact. Core workload
  gauges stay absent without queues, as accepted in `1b93a66`.
- Extend existing config parsing/dump/profile validation, preserving alias,
  precedence, trimming/case and invalid-value behavior. No new configuration key.

## Primitive and storage constraints

Negative samples are ignored; zero counts. Original millisecond samples use
whole milliseconds, then convert to nanoseconds with signed-i64 saturation.
Scheduler switch duration uses raw nanoseconds. D20 changes only aggregate sum
range: u128 accumulation, then float conversion for exported seconds. It must
pass the original overflow input with a positive sum; do not reproduce Java's
negative aggregate or use u64 saturation as a substitute.

Max uses the actual Micrometer wall-clock algorithm: three slots, 60-second
rotation, rotation phase established at timer construction, record/read rotation
and rollback behavior. It is not a monotonic 180-second sample TTL. The published
staggered sample expires at wall 240 seconds after being recorded at 100 seconds;
count/sum/buckets remain cumulative when max expires.

Use fixed per-function state with the existing capacity-generation lifecycle.
BASIC should not allocate denied init/queue/completion timers or histograms;
detailed storage may be allocated once per function. No observation history,
extra name map or per-execution timer-finished flag. Existing completion/removal
state is the exactly-once authority. Measure actual layout, not speculative RSS.

Do not format large scrapes or copy all histograms while holding the global
capacity lock. A per-function timer owner referenced by the existing entry is
acceptable; no second registry. Counter/capacity reads and governor scalar
snapshots must not clone histogram arrays. Preserve generation fencing and
removal/re-registration without recreating absent meters. Provider callbacks,
formatting and invocation callbacks stay outside capacity/invocation/engine locks.

## Event placement and minimal execution state

Read the actual original completion/terminal/retry/queue methods and make a
source event map before coding. Reuse admission Instant and InvocationKind where
already present. Add only the attempt timestamps/kind genuinely missing:

- Service latency is final observed attempt start→completion, not every retried
  attempt. Queue wait is that attempt's enqueue→start; reset attempt timestamps
  on retry. Do not copy function names on every dispatch for metrics.
- NO_ATTEMPT skips active timers. NOT_MEASURABLE skips the corresponding timer;
  callback-before-dispatch and warm input refusal still keep their already
  accepted scalar warm/outcome behavior. Earlier attempts that lead to retry
  are not final latency samples.
- Every actual terminal settlement records original admission→terminal e2e and
  the path/outcome completion timer, including passive queue expiry/removal,
  retry refusal/D18, administrative expiry with no waiters, and discarded
  archives. Caller wait timeout alone, replay, archive expiry, admission cleanup
  and shutdown do not create a new terminal timer.
- Completion category is success; otherwise timeout only for code `TIMEOUT` or
  suffix `_TIMEOUT`; otherwise error. EXECUTION_EXPIRED is error.
- Init timer samples raw optional init duration only when cold. Preserve the
  difference between absent and explicit zero internally while keeping the
  existing public cold-start archive behavior (missing displays zero, -1 null,
  other negative values preserved). Prefer raw optional storage with normalization
  at the existing status boundary over another lifetime presence flag. Review
  every compact/archive/replay serialization path and run existing wire tests.
- Extend existing temporary outcome/notification tuples with compact scalar
  timing observations. No extra TerminalAnswer Arc or duplicate terminal name
  solely for classification; record after releasing the invocation monitor.
- Scheduler timer samples committed/noop/refused at the existing switch observer
  boundary, outside the engine gate. Preserve independent observer replacement,
  panic handling and the existing lazy switch counter series.

Provide a generation-scoped function observation snapshot of service count/total
milliseconds, e2e count/total milliseconds and dispatch count. It must read the
same timer state used by export, remain cheap, and return no replacement's data
for a stale owner. No governor task is part of this timer increment.

## Tasks and verification

- [x] Source event map and wire-field audit; exact timer primitive tests against
      published source oracles (including negative/zero, bounds, staged max expiry,
      nonzero construction phase, rollback and approved D20 overflow behavior).
- [x] Lifecycle-owned timer state, minimal observation snapshots and BASIC/ADVANCED/
      SOAK export/configuration. Tests must fail on missing functionality first.
- [x] Final-attempt and terminal event integration through existing ownership;
      raw-init preservation and scheduler switch timer. No silent approximate phase.
- [x] Focused component and real local HTTP cases: held callback/drain, duplicate/
      stale callback, multiple retries, callback before dispatch, warm reader
      refusal, keyed replay/gone, queue expiry/removal, admin exact boundary with
      no waiters, replacement fencing, archive budget discard, init missing/zero/
      negative/large and all three profiles. Use deterministic clocks for exact
      timing; process tests should assert counts/categories and sensible ranges.
- [x] Implementer runs focused tests and feature-specific Clippy/fmt, writes
      concise progress/provenance/limits and hands off without committing/pushing.
- [x] Root reviews lock/ownership/snapshot cost and all finalization callers,
      adds independent tests, runs a stable-source four-composition all-target
      Clippy/test/process/SDK matrix and verifies unchanged SDK hashes.
- [ ] Accept only the complete timer/profile increment. Build clean release
      artifacts and measure a small documented local checkpoint if needed for
      the new detailed-storage cost; do not label it full-port or edge certification.

Sources: [distribution/max/overflow oracle](../../../tools/java-oracles/timer-distribution-semantics/README.md),
[original application exporter](../../../tools/java-oracles/application-metrics-export/README.md),
[D20 decision](../../reviews/2026-12-03-timer-sum-overflow.md).
