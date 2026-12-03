# Sync queue: independent review

The sync-queue increment is accepted after the stable-source feature/process/SDK
matrix and release diagnostic. DeepSeek implemented the
[binding plan](../superpowers/plans/2026-12-03-sync-queue-integration.md), with
Codex independently reviewing and correcting the integration. Java and SDKs
remain read-only. Original-source component oracles are not whole-Java-server
parity tests.

## Findings and corrections

| Finding | Independent failure | Correction / verification |
| --- | --- | --- |
| Submit sample recorded too early | Real engine warm-input failure publishes a nested retry; candidate admits twice instead of once | Borrowed scoped guard records after the whole submit body, including nested completion and panic cleanup; regression passes |
| Samples outside SYNC_QUEUE | FUNCTION_QUEUE submit creates a 30-second global estimate instead of no samples | Attach observer only for immutable SYNC_QUEUE; regression passes |
| Immediate maintenance | Paused clock shows state removed before the first 500 ms | Initial sleep and fixed delay after each maintenance; regression passes |
| Generic overflow counted as refusal | Real HTTP returns 500 and drains but increments fresh refusal count | Count only actual policy rejections; both sync/async zero-counter checks passed on diagnostic v3 |
| Cancelled durable DELETE skips cleanup | Owned save commits after caller cancellation, but estimate stays 15 seconds instead of global fallback 2.5 seconds | Cleanup in existing owned retirement hook; regression passes after joining mutation and shutdown |
| Wrong deadline/policy ordering | Overflowing duration with estimated-wait limit zero returns 429 instead of generic 500 | Capture generation, compute deadline, evaluate policy, then check missing generation; ten-case root process runs passed on both debug and release compositions |
| BASIC exports named sync metrics | HTTP scrape returns seven named series that Java's original profile filter denies | Preserve global empty-tag depth/capacity; return before named snapshots for BASIC. Root HTTP regression and all 13 sync integration tests pass |

The first, second, third and fifth failures were reproduced against an isolated
candidate snapshot using real native engine, completion, estimator and catalog
paths. Root reran the three submit/profile/durable-delete regressions together:
**3 passed**; initial maintenance: **1 passed**. Fresh queued admission also passed
its independent generation regression: initial physical ticket uses the current
name-resolved generation, while retries retain the immutable logical generation.
That regression does not force replacement during estimator evaluation.

The BASIC profile correction follows original `MetricsProfileConfiguration`:
BASIC retains global sync gauges; SOAK exports named depth/capacity, admitted,
rejected and three reason series. Detailed integration tests explicitly select
SOAK; their assertions were retained. No compatibility deviation was introduced.

## Simplifications reviewed

One `admit_queued` path owns record/channel/context setup and coordinator
publication. A private placement enum selects direct capacity, sync gateway or
per-function queue. Disabled fresh sync can retry through the existing queued
coordinator; there is no third coordinator or transport loop.

Redundant registration flags, duplicated parser staging, one-field settings
wrapper and duplicate reservation-count accessor were removed. Header/counter
reason labels share one mapping. The submit guard borrows its module and function
name instead of allocating/cloning per submit. Maintenance `Drop` uses exclusive
access to its handle; explicit close aborts and joins cancellation-safely. The
owned task holds only a weak reference. No new dependency or default module.

## Diagnostic artifacts

These frozen debug binaries are historical candidates, not final release builds:

| SHA-256 | Configuration / observation |
| --- | --- |
| `870b89f87572e95da3bf0612a3df0396d34c7c58cf483794b8116a4deb37ed6f` | Sync-only; six of seven initial HTTP cases passed, live expiry incorrectly returned 200/error |
| `160c0b894d93d0a63dbc8c47b042940ccdbe85355b90dc0a47761da3a52fcca0` | Both modules, explicit SYNC_QUEUE; expiry fixed, generic overflow refusal counter failed |
| `2bd939e6d66f0010f80fe699841872fb982f0c7ef07232f3e15b7182d2dfd1b5` | Sync-only; all eight then-existing HTTP cases and 41 Binder rows/four precedence cases passed; subsequently added ninth ordering case failed |

The config comparison includes five final-validation overrides derived from
original constraints: the Java Binder probe did not execute Bean Validation or a
full context. The original implementation session exceeded its context window;
its saved code was reviewed and a fresh xhigh session completed the correction
batch. No successful completion was inferred from the interrupted session.

The independent process harness now has ten cases, adding async archived-timeout
202 replay to the nine implemented cases. Root final checks use explicitly built,
frozen sync-only and combined artifacts, never an assumed feature set in target/.

## Test-harness port reuse

Two initial final-matrix attempts stopped in catalog process tests: one child
reported `Address already in use`; another invalid-start test found a supposedly
closed port accepting connections. The helper dropped its ephemeral listener
before spawning the child and could hand the same address to another concurrent
test. A focused old-helper regression allocated 1,024 addresses but obtained only
956 distinct addresses. Exact competing socket owners in the original failures
were not captured.

DeepSeek's test-only correction remembers issued addresses in a process-local
set, claiming each while its ephemeral listener remains bound. The focused test
then passed; ten complete catalog suites passed with their default concurrent
execution (11 tests each). Server timeouts and concurrent behavioral assertions
were not weakened. This prevents address reuse by that test binary; it does not
reserve against unrelated processes. The original failed runs are retained in
local evidence, not reported as passing matrices.

## Acceptance boundary

Acceptance required core/async/sync/both full suites, composition, Clippy,
formatting, local process contracts, relevant SDK/TLS probes, source hash stability
and SDK hash equality. Commands use actual exit statuses; a Cargo command piped
to `tail` without `pipefail` is not proof. Release manifests and scoped local
footprint were also required and are recorded below.

The module does not close M3: aggregate metrics/timers, autoscaling and concurrency
control remain open. Public runtime-config HTTP is M5; private engine hot
switching is preserved. No VM, provider integration, full edge soak or complete
port compatibility is claimed.

## Final source verification

The stable-source run completed with exit status zero after the corrections.
Core, async-only, sync-only and both-feature suites passed, as did all-target
Clippy, formatting, three metadata/OpenAPI combinations and the two real CLI
roundtrips. Frozen sync-only and combined artifacts each passed all ten process
cases and the 41-row/four-precedence startup comparison. The async artifact
passed its 11 ownership cases and seven metric cases. Combined default
FUNCTION_QUEUE passed Rust/Python SDK cases, HTTPS and pool deadlines.
[Exact evidence](../testing/m3-sync-queue-verification.json) records the source
manifest hash, suite counts and artifact identities. SDK hashes are unchanged.
Release verification also passed on both exact compositions: ten process cases,
41-row/four-precedence config comparison, SDK Rust/Python and HTTPS, plus a scoped
16-invocation retention/drain diagnostic. See the [release receipt](../testing/m3-sync-queue-release-diagnostic.md).
The sync increment is accepted; remaining M3 work stays open.
