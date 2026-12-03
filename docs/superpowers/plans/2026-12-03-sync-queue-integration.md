# Sync queue integration plan

Status: sync integration accepted on 2026-12-03 at source `a786103`, after the
independent feature/process/SDK matrix and both release compositions. See
[final evidence](../../testing/m3-sync-queue-release-diagnostic.md). The stages
below record the binding implementation requirements and completed sequence;
remaining generic observability/control work is tracked in the queue/scheduler plan.

Goal: deliver usable `sync-queue` and combined async/sync artifacts on the existing
engine, preserving admission policy, retries, deadlines, lifecycle, metrics and
private hot switching. Public runtime-config HTTP remains M5.

Base: accepted queue metrics `7f7494a`; Java baseline
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Codex owns architecture and acceptance;
DeepSeek implements bounded assignments with explicit xhigh. All execution tests
are local, SDKs/Java are read-only, no new dependency or default module.

## Evidence and binding constraints

Use the original-source oracles under `tools/java-oracles/`:

| Oracle | Executed scope |
| --- | --- |
| `sync-wait-estimator` | 22 sequential observations, one original class |
| `sync-admission` | 26 observations, six original classes |
| `sync-window-edges` | 12 signed/overflowing-window observations |
| `sync-properties-binding` | 41 real Binder observations, two original records; no Bean Validation handler |
| `sync-metrics-export` | Six real registry scrapes, two original classes; depth reader fixtures, no gateway |
| `sync-window-wrap` | Four diagnostic Java observations of issue #294; incorrect outputs are not desired Rust expectations under approved D19 |
| `sync-epoch-clock` | Ten original estimator observations for epoch phase and second-based clamping |
| `sync-gateway-boundaries` | 22 observations over 35 unchanged gateway/engine/admission/capacity sources; five explicit stand-ins, two Spring JARs; no HTTP/context/record lifecycle |
| `retry-publication-overflow` | Eight observations over 35 unchanged completion/record/ownership sources; five explicit stand-ins, throwing scheduler fixture; no gateway/HTTP/full store |

These are component proofs, not Java whole-server parity. The implementation
must also follow the gateway/coordinator/configuration call sites and add real
native HTTP tests.

Preserve D15's existing limits, D16 hot switching, D17 logical generation identity
and D18 retry-input failure settlement. Never create an additional scheduler,
transport implementation, historical-name registry or per-function task.

## Stage 1 — Shared feature plumbing and typed configuration

Files: Cargo feature declaration; `lib.rs`, `config.rs`, `startup_input.rs`,
`queue.rs`, `state.rs`, `invocation.rs`, `api.rs`, capacity/metric cfg gates;
new private `sync_queue.rs` if it keeps the module cohesive.

- Generalize common queue machinery to either queue feature. `sync-queue` must
  not imply Cargo `async-queue`. Register per-function only for async and shared
  only for sync; both modules register both. Existing default selection and
  explicit unknown-strategy rejection follow the actual registered set.
- Module identity, admission profile and async capability are independent.
  Java's async module registers only a strategy. With any engine, explicit
  async-enabled may enable the endpoint even in a sync-only artifact. Defaults
  remain sync-only → SYNC_QUEUE/shared/async false; both → FUNCTION_QUEUE/
  per-function/async true. Explicit FUNCTION_QUEUE with only shared strategy is
  valid. Do not add a `has_async_module && async_enabled` restriction.
- Implement the eight settings with original defaults: enabled true,
  admission-enabled true, max-depth 200, max-estimated-wait 2s, max-queue-wait 2s,
  retry-after-seconds 2, throughput-window 30s, per-function-min-samples 50.
- Reuse the signed `boot_duration` parser and existing Spring integer parsing.
  The three integer fields are positive; durations are non-null, not positive.
  Keep negative/zero durations and exact overflow normalization. Sync booleans
  use Binder grammar, unlike the custom async flag parser. Errors name the
  failing property. Preserve argument/environment precedence and absent-module
  unsupported diagnostics.
- Store the five mutable runtime settings as one coherent mutex-protected
  snapshot. Depth/window/min-samples stay immutable. No public admin stub.
- Add focused configuration/feature tests, including the 41 Binder rows and
  default/explicit profile-strategy-capability combinations. Keep legacy core
  and async assertions. This stage alone does not advertise an implemented sync
  module in xtask or claim ignored settings are a usable module.

## Stage 2 — Bounded estimator (D19 approved; execute first)

Files: private estimator within `sync_queue.rs` or a small dedicated module;
focused library tests cross-reading the recorded Java observations.

- One mutex, a global ring and a bounded map of per-function rings. Exactly 31
  slots and the existing 8,192-state limit; no event history or CAS retirement
  framework. Keep count saturation and lazy state creation.
- Preserve source window conversion: representable nanoseconds clamp to
  [0, Long.MAX_VALUE/2], any Java toNanos overflow selects that maximum, bucket
  width is ceil(window/30) with minimum one, throughput divisor is at least one
  whole original second. Use epoch timestamps and source clamping/monotonic max,
  not an arbitrary process-start offset that shifts bucket boundaries.
- Preserve lower-window function sample threshold, global upper-window fallback,
  full-live-table refusal, on-demand idle eviction, periodic maintenance and
  removal retaining global history. Match the 22 ordinary and 12 edge rows.
- Approved D19 fixes truncated bucket identities. Use full identities and add
  regressions expecting
  expired samples to remain expired and fresh samples to be counted. Record the
  actual native layout and cost; do not promise reduced memory from this change.
- Maintenance is owned and joined, at 500 ms fixed delay. Do not condition it on
  mutable enabled: admitted work/retries drain while disabled. Omitting the task
  outside immutable SYNC_QUEUE is acceptable only after confirming the estimator
  has no production writer/reader there. Preserve worker ownership and no cycles.

## Stage 3 — Admission, direct-to-queue retry and deadlines

Files: `queue.rs`, `invocation.rs`, `api.rs`, sync configuration/estimator module;
new `tests/m3_sync_queue.rs` and focused ownership regressions.

- Evaluate depth first, then estimated wait with subsecond precision. Zero max
  estimated wait rejects when filtering is enabled; equality is admitted.
  Admission-disabled skips the estimate filter, not the depth cap.
- Read pending count in O(1) under the existing engine gate; it excludes claimed/
  submitting tickets. The hard reservation cap includes them. SYNC_QUEUE uses
  max-depth as the hard engine cap; other profiles keep 10,000. Function cap
  stays max(1, queueSize).
- Fresh sync uses the gateway only when profile SYNC_QUEUE and runtime enabled.
  Disabled fresh sync is direct. Already-admitted work and retries drain across
  disable; async front and retries delegate according to the immutable profile,
  as Java's enqueuer does, without a new mutable-enabled check.
- A direct first attempt under disabled SYNC_QUEUE can have queued retries.
  Separate initial admission from retry capability. Prefer extending the existing
  queue coordinator with an optional initial direct lease, reusing its transport
  helpers and grant ownership, over another coordinator. Atomically initialize
  record retry capability/channel. Direct first attempts keep their two-reader
  ownership path and direct admission count; queued first attempts keep theirs.
- Retry generation stays the logical generation even if initial direct capacity
  was acquired by name from a later physical generation. Retain all cancellation,
  key-publication, post-publication retry and old-generation cleanup fences.
- Gateway deadlines use fresh now plus the signed max queue wait. Delayed retries
  with notBefore > now and notBefore >= deadline are refused with TIMEOUT and
  preserve the previous error. Initial zero/negative waits may enqueue an already
  expired ticket. Preserve checked Java Instant range failures rather than
  silently clamping or inventing startup positivity requirements.
- Feed the estimator at the adapter's submit-settlement boundary, including failed/
  stale/warm submits and panic cleanup. Do not wait for physical HTTP completion
  or callback; expiry/removal before submit is not a sample.
- Queue expiry sets canonical TIMEOUT with QUEUE_TIMEOUT / Queue wait exceeded.
  A live sync waiter gets 429 empty with Retry-After and lowercase
  X-Queue-Reject-Reason:timeout, while archived keyed timeout replay is 200 with a
  timeout envelope and null error/output/headers. GET retains canonical state and
  error. Preserve distinctions in delivery-cache keys if serialized views differ.
- Preserve door-specific refusals: explicit async admission through SYNC_QUEUE
  uses the enqueuer's boolean result and generic empty 429, rather than inheriting
  the synchronous rejection headers. Gateway reason counters still observe the
  refusal. Async archived timeout replay remains 202 with a timeout envelope.
- Add real HTTP cases for both admission refusals, queue expiry, caller timeout,
  retry before/at deadline, direct-initial queued retry, disable/drain, replay,
  reader failure and delete/re-register. No swallowed JoinErrors or relaxed
  assertions to accommodate a defect.

## Stage 4 — Metrics, private switching and composition

- Reuse capacity lifecycle ownership for sync metric cells; no extra historical
  name map. Preserve current function queue-size capacity without a new lifecycle
  authority. Decide the smallest safe source for that value in final review.
- Expose sync depth/capacity global empty-function-tag series and per-function
  series, admitted/rejected counters and three reason counters. Generic path
  counters count fresh HTTP admissions; gateway counters also count retry enqueue
  attempts. Sync per-function series disappear on removal immediately, unlike
  generic workload gauges with engine reservations. Depth is zero outside
  SYNC_QUEUE. The real six-scrape oracle covers metric lifecycle but not the
  configuration-owned global capacity gauge; test that separately in Rust.
- Expose only registered strategy gauge labels and use actual active strategy.
  Existing switch limits/epochs/no-op behavior remain. Test both directions with
  queued work, stable IDs/results and unchanged admission policy. HTTP switching
  stays M5; generic switch timers/counters remain tracked observability work.
- Compose the pinned Java sync OpenAPI overlay. Update module/build availability
  only when the gateway works. Exact manifests for sync-only, both and metadata
  combinations must not invent an implied async module.

## Stage 5 — Independent acceptance

DeepSeek hands off reviewed files, exact executed tests and honest remaining scope,
without committing/pushing. Codex reviews event placement, locks, generation and
input ownership, then runs the final checks on stable source hashes:

- Core, async, sync and both-feature full test suites; appropriate OpenAPI/metadata
  composition cases; Clippy all targets and formatting.
- Independent real-process admission/deadline/retry/profile tests on frozen
  binaries, plus relevant existing ownership and SDK regressions.
- Original SDK hash comparison and contract/configuration inventory.
- Release artifacts with exact module manifests and a scoped local footprint
  diagnostic. Do not represent a brief diagnostic as a full edge soak or the
  footprint of the complete port.

Publish concrete evidence and limitations, commit/push the accepted module, and
continue remaining M3/common observability. Neither Task 4 nor M3 is automatically
closed by this module. No VM, remote runtime test, deployment or infrastructure
change is authorized as an implicit verification step.

## Architecture review rulings

The DeepSeek analysis is a source map, not acceptance. Codex requires these
corrections before implementation:

- Reject the proposed process-start-relative estimator clock. Java floors epoch
  timestamps into buckets and clamps by epoch seconds before adding nanos; a
  shifted origin changes boundary membership. Preserve the exact source clock
  conversion, including negative timestamps and the two clamp boundaries.
- Do not defer disabled-sync initial-direct / queued-retry support as an optional
  compatibility residue. It is required for delivery and should extend the
  existing coordinator rather than introduce a third transport loop.
- Keep the bounded estimator independently testable before feature integration.
  No maintenance task, configuration promise, or buildable sync module is needed
  for this first component assignment. Production integration comes afterward.
- A mutex replaces the Java retire protocol; it does not eliminate allocation
  when a new function state is created. Steady-state updates allocate no event
  history. Measure layout separately from allocator/RSS and throughput.
- Admission reads pending depth before estimator evaluation, then publishes under
  the engine gate. Release each lock before acquiring the next. The pending
  snapshot is advisory; the engine's reservation cap remains authoritative.
- Java Instant overflow during retry publication follows the existing previous-
  answer settlement: `AttemptCompletion.publishRetry` catches RuntimeException
  and Error, releases queued input and calls `concludeExhaustedRetry`. DeepSeek
  described this as undefined/stuck; source inspection disproves that claim.
  Two component probes now verify the gateway exceptions and completion
  settlement separately (`sync-gateway-boundaries` and
  `retry-publication-overflow`); they are not an end-to-end or HTTP execution.
  Preserve checked Java Instant range and this settlement; no new decision.
- Fresh queued admission resolves the active capacity generation by name at
  publication, while the logical record keeps its captured generation. The
  original gateway boundary probe now verifies current ticket/lease generation
  after replacement; it has no execution record and does not prove retry identity.
  The existing native initial publication used the old captured generation. Root
  reproduced its `Err(Saturated)` with a deterministic regression; correct this
  toward Java while retaining immutable logical-generation retry fences.

## Stage 2 acceptance

The bounded estimator is accepted as a test-only component on 2026-12-03. Root
verification: 440 core-library and 458 async-library tests passed, one existing
ignored test in each; Clippy, formatting and SDK hashes passed. Root added ten
original Java epoch observations and a native concurrent dispatch/maintenance
regression. See [review](../../reviews/2026-12-03-sync-estimator-root-review.md).
This was the earlier component-only acceptance. Production integration and
release verification subsequently completed at `a786103`, as recorded above.
