# Core generic path-counter root review

Status: accepted after corrected implementation, source review and independent final verification.
Date: 2026-12-03. Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`;
preceding accepted native runtime `bed00aa`.

## Source correction

The initial plan wrongly proposed exporting workload gauges in the no-module
core. Root inspection found the sole production WorkloadMetricsBinder factory
inside SchedulerConfiguration, conditional on a SchedulingStrategy bean.
InvocationEnqueuerAutoConfiguration supplies the no-queue fallback without a
workload binder. Core must therefore omit the four workload families, rather
than invent zero queue/backlog gauges. DeepSeek's initial tests for core gauges
proved the proposed implementation, not compatibility. Root rejected that part
before acceptance and requested its removal. No public compatibility deviation
or new user decision is required to correct this mistaken assumption.

Generic path counters do belong to core: Metrics.registerMeters eagerly creates
admitted/refused/replayed for both invocation kinds. Direct admission is observed
before physical capacity acquisition; quota and waiter failures before admission
are different. InvocationExecutionFactory.replayOf observes Live, Settled and
Gone once per request, before waiter reservation. Existing name-scoped lifecycle
and once-per-request replay authority are reused. SDKs remain unchanged.

## Implementation review

DeepSeek removed the rejected core gauge export and the empty reservation-map
helper. Queue builds retain one shared capacity snapshot and gauge/counter order.
Root additionally removed a temporary vector of cloned counter names and the
subsequent map lookups: counter rendering now borrows owned entries from that
same snapshot. Rendering remains outside the capacity lock. The six fixed u64
cells reuse each existing capacity-generation entry; no independent metric map,
execution flag, dependency or default module was introduced.

## Independent evidence

Root's corrected zero_BASIC process test against the old accepted core exited 1
with exactly six missing generic counter series; workload-gauge absence passed.
The earlier broader red included the now-rejected gauge expectations and is not
proof of their necessity. Before candidate execution, root corrected independent
expectations to require absent workload/scheduler/sync-module families in core
BASIC and SOAK, and preserve queue-feature gauge expectations.

The seven core/six-per-queue-composition child-process cases cover registration,
BASIC/SOAK filtering, direct capacity versus quota refusal, two replay waits,
callback completion before physical drain, update/removal/re-registration,
waiter-quota replay, discarded-outcome 410 replay and core retry without a new
admission. All 25 cases passed on the frozen final development binaries.

## Limits

This increment does not implement timers, ADVANCED, profile-info, offload or the
remaining modules. D20 timer overflow arithmetic remains outside its scope.
No release size, RSS improvement or full-port completion is claimed. Original
Java source inspection and finite exporter oracles are not a full Java HTTP
runtime integration test.

## Final verification

Core: 827 passed, three ignored; async: 783 passed, one ignored; sync: 761
passed, one ignored; both: 809 passed, one ignored. Metadata/OpenAPI: four passed.
All-target Clippy passed for workspace, each queue composition and both queues
with metadata; formatting passed. The 25 new path-counter process cases and
75 prior application/outcome-counter cases passed, plus async queue 11, queue
metrics seven, sync ten, combined ten, HTTPS three, Rust SDK three and Python
SDK three with callback/retry/keyed replay. All 262 SDK file hashes stayed
unchanged. Contract inventory: 40 cases, 15 M2 scenarios, 72 configuration keys.
Source manifests before/after the complete matrix are byte-identical.

[Exact counts and artifact hashes](../testing/m3-core-path-counter-verification.json).
Reproduce the new process checks with `python3 scripts/check_core_workload_local.py
--binary PATH --composition core` (also `async`, `sync`, `both`). The filename
retains the original work-item name; its core expectations explicitly require
workload-gauge absence. No release footprint or RSS result is claimed here.
