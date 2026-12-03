# Outcome counter root review

Status: accepted after independent source review and final matrix. Date: 2026-12-03.
Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; preceding native
counters accepted at `8086889`, implementation plan `4204096`.

## Review

Four fixed cells extend the existing capacity-generation state. A temporary
CompletionObservation carries success/error and an optional cold/warm category.
The generation check and increments share the capacity mutex, reusing the
accepted retry authority. Registered zero, update preservation, retirement and
replacement lifecycle remain controlled by the existing entry. No extra
per-execution flag, timestamp, history, dependency or default module was added.

Root inspected the original completion facade and administrative-expiry source.
Active conclusions differ from passive terminal settlement: normal final
attempts record success/error and cold/warm; retry publication refusal/failure,
D18 and administrative expiry record error without cold/warm. Warm input refusal
and callback before dispatch still count warm despite no physical dispatch.
Queue expiry/removal/rejection, admission cleanup, shutdown and retirement do not
acquire an active outcome event. The existing completed/removal authority handles
duplicate and late callbacks. There is deliberately no generic outcome hook in
publish_terminal.

Root reviewed each hook: conclude_attempt, refuse_retry, conclude_retry_refusal
and sweep_at emit after releasing the invocation monitor. Existing name copies
are moved into observations. Sweep extends its existing temporary notification
vector, including zero-waiter records, instead of creating parallel state. Root
clarified a comment to describe moving the name rather than a new allocation;
no functional implementation correction was needed by this review.

The native atomic fence does not reproduce Java's separate check/lookup race
that could attribute a stale sample to a replacement. This follows the accepted
retry generation authority. D18 error-only completion is the already-approved
native correction; Java's defective preparation throws without concluding.

## Independent evidence

The old accepted core binary failed the new BASIC series check because all four
series were absent. This is a genuine missing-feature RED. DeepSeek did not
capture a separate test-first red; its initial borrow-checker E0499 was corrected
before its tests passed and is not reported as behavioral regression evidence.

Before testing new counters, root qualified the HTTP fixtures against old frozen
binaries: combined twelve and core eight scenarios passed with metric assertions
explicitly disabled. Those preflights prove fixture behavior only, not counters.
A frozen intermediate sync-capable candidate then passed all twelve real HTTP
counter scenarios. It is not final-source or release evidence.

After handoff, two independent deterministic tests passed: administrative expiry
without waiters at the exact lifetime boundary (not one nanosecond earlier),
exactly once on repeated sweeps, and old expiry excluded from a replacement's
meters. See `tests/support/outcome_counter_admin_root_review.rs`.
The final four-composition feature/Clippy/process/SDK matrix passed.

## Scope

Timers/histograms, ADVANCED, remaining core path/workload observability, offload
and the rest of M3–M6 remain open. No current release footprint or global memory
bound is claimed. Original exporter and retry-observer probes retain their
finite, separate scopes; neither proves full Java HTTP event placement.

## Final verification

Full core: 819 passed, three ignored; async: 782 passed, one ignored; sync:
760 passed, one ignored; combined: 808 passed, one ignored. Metadata/OpenAPI:
four passed. Workspace and four feature selections passed all-target Clippy;
formatting passed. All 42 outcome scenarios and 33 preceding application-counter
scenarios passed on frozen child-process binaries, plus async queue 11, queue
metrics seven, sync ten, combined ten, HTTPS three, Rust SDK three and Python
SDK three (callback/retry/keyed replay). All 262 SDK file hashes remained unchanged;
contract inventory verified 40 cases, 15 M2 scenarios and 72 config keys. Source
manifests before and after the final matrix are byte-identical.

[Exact results and hashes](../testing/m3-outcome-counter-verification.json). The
Java checkout remains on the pinned baseline with only its pre-existing
performance-document changes. No runtime source was changed after verification.
