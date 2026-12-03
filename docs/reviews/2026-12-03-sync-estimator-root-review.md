# Sync wait estimator: independent component review

Accepted as a **test-only foundation** on 2026-12-03, after DeepSeek xhigh
implementation and Codex source review/verification. Production remains at the
accepted queue implementation: no sync feature, gateway, maintenance task or
public configuration is delivered by this increment.

The estimator uses one mutex, a global ring and a bounded map of function rings.
Each ring has 31 fixed slots with full signed bucket identities, implementing
approved D19. Review checked epoch-second clamping before fractional addition,
negative floor/ceil math, monotonic time, signed-window overflow normalization,
count saturation, lower/upper sample bounds, full-table refusal and idle eviction.
Function removal keeps global history. There is no event log, CAS retirement
protocol, dependency or per-function task. Map/name allocation occurs on state
creation; bounded cardinality does not imply zero allocation or a measured RSS.

Root rejected the earlier analysis proposal to shift time to process startup.
Ten additional observations from the unchanged Java estimator demonstrate that
bucket phase and second-based clamping are observable. The final implementation
passes these observations. Root also disproved the analysis claim that deadline
overflow during retry publication has undefined settlement: the original
`AttemptCompletion.publishRetry` catches it and concludes with the prior answer.
That gateway behavior remains integration work, not a result of these tests.

Root independently compiled the candidate component and then added two tests to
the library: the ten-row epoch oracle, and four concurrent producers with 20,000
dispatches plus 1,000 maintenance passes. The latter preserves exactly two
function states, 20,000 global samples and 10,000 per-function samples. All thread
joins are checked. This is native concurrency evidence at one supplied timestamp,
not a Java concurrency comparison or throughput measurement.

Final verification used `.local/m3-estimator-root-final-checks.sh`, real command
exit statuses, locked/offline Cargo and identical source hashes before/after:

| Check | Result |
| --- | --- |
| Core control-plane library | 440 passed, 0 failed, 1 existing ignored |
| Async control-plane library | 458 passed, 0 failed, 1 existing ignored |
| Clippy workspace/all targets and async/all targets | Passed with `-D warnings` |
| Formatting | Passed |
| SDK source hashes | 262 unchanged |

The tests compare 22 ordinary, 12 signed-window and 10 epoch observations from
original Java component probes. D19's two corrected wrap outputs deliberately
differ from the Java bug. The initial RED was a missing-module compile failure;
it is not evidence that the behavioral regressions failed against an earlier
native estimator. There was no prior native estimator.

Measured `size_of`: slot 16 B, ring 496 B, estimator state 552 B. These exclude
HashMap backing storage, names, allocator overhead and RSS. Full runtime suites,
SDK runtime integration and release footprint were not repeated because this
component is compiled only in tests. No HTTP/Spring parity, production timing,
maintenance ownership or complete Task 5/M3 acceptance is claimed.

Machine-readable hashes and results:
[m3-sync-estimator-verification.json](../testing/m3-sync-estimator-verification.json).
