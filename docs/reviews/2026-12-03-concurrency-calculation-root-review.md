# Private concurrency calculations — root review

2026-12-03. Accepted as a **test-only foundation**, not an enabled concurrency-control module.

Reviewed static/adaptive configuration, cooldown updates even when clamped, invalid-sample re-baselining, inactive-mode retention, replica ceilings, interval first-sample behavior, damped forecast state and ordered weighted allocation against the pinned original Java implementations. Compact caller-owned state replaces Java's separate per-helper name maps; no locks, runtime task, dependency or public configuration were introduced. D21/D22 remain approved for later governor/SLO/SOJOURN integration.

The published [static/adaptive oracle](../../tools/java-oracles/concurrency-calculations/README.md) freshly reproduced 42 observations, SHA-256 `d988ceced7d436549fefb7bb3c386e728a53219c0696afc47ed90170373e6dba`. It uses 14 unchanged production classes, one annotation stand-in and one annotation JAR, not Spring or a running Java service. Existing allocator/interval/forecast oracles provide 15/13/17 additional observations.

Root independently executed a sequential Java boundary probe and added a Rust regression covering its 12 observations: cooldown retained at a clamped maximum, raised maximum, zero-total re-baselining, inactive-mode sample exclusion, changed bounds without completions and replica/configured ceilings. All 14 focused tests pass. No functional implementation correction was needed.

Final local locked/offline checks on unchanged source bytes:

| Composition | Library tests passed | Ignored | All-target Clippy |
|---|---:|---:|---|
| Core | 465 | 1 | Pass |
| async-queue | 486 | 1 | Pass |
| sync-queue | 486 | 1 | Pass |
| Both | 499 | 1 | Pass |

Formatting passes; 262 SDK files unchanged. Original Java checkout retains only its pre-existing performance-file changes. No process, runtime integration, release size or RSS claim is made for test-only calculations. Root evidence is under ignored `.local/m3-calculation-root-final/`; source hashes were rechecked after the matrix.
