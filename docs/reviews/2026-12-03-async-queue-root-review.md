# Independent review of the first async-queue integration

Status: usable async HTTP/ownership increment accepted after independent checks. This does not close
M2, M3, or the queue plan's observability requirements. DeepSeek implements;
Codex reviews source, adds independent regressions, and checks real local
processes. Java baseline: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
SDKs remain unchanged. No VM or remote application test is used.

## Defects reproduced during review

Each row describes an actual failing assertion on an intermediate implementation,
not a hypothetical concern. Passing observations below refer to the first
handoff, before the final profile correction. Final acceptance is recorded below.

| Defect | Independent regression | First-handoff recheck |
|---|---|---|
| Terminal callback leaves a pending retry consuming the queue slot until old HTTP drains | `m3_async_root_review::terminal_callback_reclaims_pending_slot_before_old_transport_drains` | Passed |
| Retry publication refusal has the same pending-slot retention | `m3_async_root_review::retry_enqueue_refusal_reclaims_pending_slot_before_old_transport_drains` | Passed |
| Delayed DELETE notification removes replacement-generation work | `async_state_root_review::delayed_delete_notification_preserves_replacement_generation_queue` | Passed |
| Buffered dispatch grant releases canonical input-byte accounting before its reader drops | `async_state_root_review::buffered_dispatch_grant_keeps_input_charged_until_its_guard_drops` | Passed |
| Deleted queue's cap metadata remains retained | `scheduler_engine_root_review::inactive_function_cleanup_releases_old_queue_cap_and_keeps_replacement_cap` | Passed |
| PATCH opening capacity does not wake the blocked queue immediately | `async_state_root_review::concurrency_patch_wakes_blocked_queue_without_waiting_for_poll_timer` | Passed |
| Overlapping queued retry preparations inherit the direct scheduler's outstanding cap | `retry_review::queued_retry_preparations_do_not_consume_the_direct_scheduler_limit` | Passed |
| Late retry publication retains a terminal or superseded ticket | Both `async_queue_root_review` tests | Passed |
| Feature-enabled DIRECT and SYNC_QUEUE without gateway schedule retries that Java refuses | `scripts/check_async_queue_local.py --case direct-retry` and `--case sync-profile-retry` | Failed on first artifact; later candidate passed both process cases |

Controlled component tests use the real native engine, capacity registry and
invocation state. The publication tests use the engine's existing clock injection
to place callbacks at the publication boundary; they do not depend on winning a
random thread race. The PATCH test uses virtual time to distinguish notification
from the safety poll and checks weak ownership after joined shutdown. The two
terminal-slot tests use real local HTTP.

## Profile compatibility

The pinned Java `ReactiveInvocationCoordinator.admitLocally` falls back to direct
initial dispatch when no sync gateway is enabled and the enqueuer's strategy is
DIRECT. `EngineInvocationEnqueuer.enqueue(task, notBefore, onRejected)` nevertheless
refuses retries for DIRECT, and for SYNC_QUEUE without its gateway. The Rust
async-feature artifact must preserve both facts. The already accepted core
without the queue feature keeps its direct retry implementation.

The independent process tests first reproduced the incompatibility against the
frozen intermediate debug binary SHA-256
`5eebd4c52d552688cef667d81b492f1a9e34b7ba0a66db8d1ae2cfedb6412ea8`.
A keyed synchronous request times out its waiter, while its first physical HTTP
request remains held. An error callback must settle with that error immediately,
release the logical reservation, retain input until physical drain, and resist
late success overwriting the selected result. Both profiles instead remained
queued on that intermediate artifact. These are native HTTP observations and a
Java source comparison, not a full Java HTTP execution claim.

Both unchanged process assertions subsequently passed on candidate SHA-256
`d3ffca7cc4326f50cbe5db0d16899e68a0a7d935bce0e2cb511a041bcc13ab78`.
This confirms the targeted correction on that frozen candidate; it does not
replace final source verification and the complete acceptance checks.

## D18 is reachable through normal queued HTTP

The same intermediate binary passed the independent `--case d18` process test:
reader cap 3, retry budget 4, first physical request held, two unspecified-attempt
error callbacks before retry dispatch. The second callback cannot retain another
queued reader. It settles with `SECOND_ERROR` and status 503, keeps input charged
until the first transport drains, and is not overwritten by that transport's late
response. Thus D18 is not merely a defensive branch exercised by artificial state.
The [Java component reproduction](2026-12-02-retry-input-preparation.md) has its own
explicit stand-in and execution-scope limits.

## Reproduction and final acceptance

Build the async-feature control plane with the local toolchain, then run:

```sh
python3 scripts/check_async_queue_local.py --binary PATH_TO_FROZEN_ASYNC_BINARY
```

The script uses Python's standard library and local loopback services. Its queue
case records RSS at three checkpoints only: these are neither sampled peaks nor
release/edge footprint certification. All process cases close and reap their
children. Existing quotas still do not provide a global physical-task/RSS bound
(D15).

Final source and assertions were reviewed; core/async/composition suites and
SDK/TLS/catalog/CLI checks passed, as did all 11 process cases on frozen async
SHA-256 `be331bb674e8e158f0a8750e82e6c891bc60fa66cc419412984ad23f2fff5e00`.
See [verification evidence](../testing/m3-async-queue-verification.json). Complete remaining queue/path
metric parity in the subsequent queue-plan work; four global diagnostic gauges
do not replace the required per-function metrics. Providers, sync-queue and public
runtime-config are still separate deliveries.
