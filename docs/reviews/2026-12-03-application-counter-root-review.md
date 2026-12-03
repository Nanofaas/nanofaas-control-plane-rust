# Application counter root review

Status: accepted after independent source review and final matrix. Date: 2026-12-03.
Java baseline: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

## Scope and implementation review

Five fixed scalar cells extend the existing capacity-generation state in every
build: enqueue, queue rejection, dispatch, retry and caller timeout. Three
engine-owned cells record lazy scheduler-switch outcomes. No dependency, default
module, SDK change, metric history or persistent per-execution metric state was
added. Existing capacity lifecycle ownership controls registration and removal.
Name-scoped events can reach a replacement registration; retry checks the logical
generation atomically with its increment.

The review follows original `InvocationEnqueueSupport.publishOrThrow` for
successful/false/thrown publications; `AttemptCompletion.completeExecution` for
preparation before retry notification; `ExecutionCompletionHandler.submitted` for
dispatch before transport; `ReactiveInvocationCoordinator` for each caller's
408; and `SchedulerConfiguration.registerSwitchObservability` for lazy switch
series. The tracked original-Metrics exporter and retry-observer oracles have
separate evidence scopes: exporter lifecycle does not establish runtime placement,
and the retry fixture does not wire concrete Metrics or terminal observations.

Queued input preparation precedes profile/generation/slot publication refusal.
Actual D18 preparation failure counts no retry or queue rejection. The approved
D18 decision explicitly preserves the existing native direct path: it does not
acquire an unnecessary queued reader merely to reproduce the Java stuck-record
bug. A generic retry publication overflow counts the already-prepared retry but
neither enqueue nor queue rejection. Legacy core direct retry acceptance also
counts enqueue, matching the original metered retry wrapper.

Root simplified DeepSeek's implementation after handoff: dispatch borrows the
existing ownership name instead of allocating a String; one temporary tuple
carries both retry observations out of the invocation monitor, replacing three
separate options and duplicate name copies. Existing ownership bindings and drop
order remain intact. Counter updates occur outside the invocation monitor and
engine gate. No scheduling behavior was changed to obtain a metric.

## Independent verification

A real old-release BASIC scrape failed because the new enqueue series was absent
(feature-absence RED). An independently frozen intermediate combined candidate
then passed all ten child-process scenarios. Those candidate results are not
final-source acceptance or release measurements.

After root simplification, the combined library suite passed 481 tests (one
ignored), and the application counter integration target passed three tests.
The final stable-source feature/Clippy/process matrix passed; exact counts,
source fingerprint and development binary hashes are in
[verification evidence](../testing/m3-application-counter-verification.json).

`scripts/check_application_counters_local.py` covers core (four cases), async
(nine), sync (ten) and combined (ten): zero/update/remove/re-registration, two
408 waiters sharing one execution, successful retry, warm reader refusal,
queued D18 failure, queue saturation, retired generation, BASIC visibility,
generic retry overflow and DIRECT profile refusal at two reader limits.
These are local child processes and actual HTTP requests, without VMs.

## Limits and remaining work

Success/error/cold/warm counters, timers, ADVANCED profile and remaining core
path/workload observability are not complete. Public scheduler switching remains
part of runtime-config integration. Accepted catalog mutations retain their
existing owned completion after caller cancellation; this increment reuses that
lifecycle authority, without claiming a new standalone cancellation proof.
No current-batch release footprint or global memory bound has been measured.

## Final matrix and initial failure

Core: 812 passed, three ignored; async: 773 passed, one ignored; sync: 750
passed, one ignored. Combined: 797 passed, one ignored; build-metadata/OpenAPI: four passed. All-target Clippy passed for the workspace and each composition, plus
combined build-metadata; formatting passed. The 33 application child-process
cases passed, as did async queue 11, queue metrics seven, sync ten and combined
ten scenarios; HTTPS three; Rust SDK three; Python SDK three with callback,
retry and keyed replay. All 262 SDK file hashes remained unchanged. Source
manifests before, at resume and after verification are identical.

The first combined run failed two pool tests: a child could not bind a listener
(Address already in use), and a pending-acquisition test exceeded its 750ms
assertion. The conflicting owner and exact delay cause were not captured. Three
isolated complete pool-target runs passed eight tests each; the subsequent full
combined suite passed. No source, timeout, assertion or concurrency changes were
made. Earlier passing compositions were retained rather than rerun. Original
failure logs remain in `.local/m3-application-counter-pool-diagnostic/`. This
evidence does not establish that the timeout and port failure share a cause.
