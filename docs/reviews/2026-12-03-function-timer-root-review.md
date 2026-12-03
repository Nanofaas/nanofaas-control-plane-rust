# Function timers and profiles — independent review

Accepted after root review and the [stable-source verification matrix](../testing/m3-function-timer-verification.json). Release footprint is measured separately. This completes the bounded timer/profile increment, not all M3 modules.

BASIC now exposes service/e2e summaries; ADVANCED/SOAK expose the detailed timer families and source-derived 68 finite histogram bounds. Queue builds expose scheduler-switch duration. Existing detailed workload/sync filters support ADVANCED; SOAK-only ownership diagnostics remain SOAK-only. Core still has no workload/scheduler families without a queue module. D20 uses u128 aggregate sums while preserving individual signed-i64 duration conversion. SDK wire behavior is unchanged.

## Review findings resolved

- Initial snapshots retained live histogram arrays alongside frozen count/sum. Root reproduced an invalid finite bucket 1 followed by +Inf/count 0 using unchanged extracted renderer functions. The actual dependency oracle confirms detached snapshots and safe collector conversion. Final snapshots own their bucket data under a per-function mutex, outside the global capacity mutex; each function is rendered and its snapshot discarded before the next.
- Initial rendering repeated HELP/TYPE per label set. Family headers are now emitted once, including six completion series and multiple registered functions. The process checker asserts metadata uniqueness.
- BASIC previously reserved two disabled timer slots inline. A single optional detailed block reduced the FunctionTimers structure from 368 to 176 bytes on local x86_64, excluding allocator and owner/lock overhead; this is a layout measurement, not an RSS claim. Detailed data is fixed, without sample history or a second function registry.
- Root additionally releases the timer owner on generation retirement. An old physical lease keeps capacity accounting alive but no longer keeps removed histograms. A Weak-owner regression failed on the candidate and passes after the change. The replacement fixture was corrected to remove before reinstall: reinstalling an active entry intentionally adopts its identity.

All terminal publication callers were reviewed: final active attempt, retry refusal/exhaustion, passive queued settlement, administrative expiry, retirement and archive discard. Existing completion/removal guards remain the exactly-once authority; observations leave invocation locks without extra answer/name clones. Raw init absence remains distinct from explicit zero internally, with normalization only at the archive boundary. Scheduler duration is independent of replaceable/panicking observers and records outside the engine gate.

Source registration is already eager: ServiceDefaultsConfiguration's listener calls Metrics.registerFunction, which calls metersOrNull/registerMeters. The implementer's initial statement about a lazy-phase divergence was corrected. Existing ADVANCED workload filters were also verified; future controller/runtime-config families belong to their forthcoming modules.

## Evidence

- Library/workspace and integration totals: core 860 passed/3 ignored; async 817/1; sync 796/1; both 844/1; metadata 4/0. All-target Clippy for four compositions plus metadata and formatting pass.
- 88 independent new HTTP cases (20/22/23/23), 100 existing counter/path cases, async 11/metrics 7/sync 10/both 10, HTTPS 3, Rust SDK 3 and Python SDK 3 with callbacks/retries/keyed replay pass. All 262 SDK files unchanged.
- Root deterministic administrative tests cover exact 50 ms expiry, no waiters, exactly-once recording and replacement fencing. The owner-retirement test preserves physical drain accounting.
- Original timer distribution/max/overflow plus construction-phase and histogram-snapshot oracles replay from pinned sources/dependencies; precise scope and hashes are in their published bundle. No Java HTTP/provider integration is inferred from primitive probes.
- Source manifests before/after the final matrix are byte-identical. Java checkout retains only its pre-existing performance-file changes.

Local receipts: ignored `.local/m3-function-timer-root-final/`; early renderer reproduction and hashes: `.local/m3-timer-render-root/`. No default module, dependency, SDK change or new dispatch limit was introduced. Governor, SLO/SOJOURN runtime and managed providers remain outstanding.
