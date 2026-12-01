# M1 absolute Rust footprint baseline

Measured locally on 2026-12-01; accepted by Codex for M1 feasibility, with the
rate limitation below. This is the partial EXTERNAL core, not the complete port.

## Result and validity

The full-duration run completed: three fresh processes, each 60 s idle and
600 s at 100 scheduled requests/s, followed by five 60 s load/drain cycles on
another fresh process. Input/output were each 1 KiB, upstream delay 5 ms,
function/client concurrency 16, retry zero, fresh client connections, HTTP on
loopback with rustls compiled in. No optional modules were selected.

**The strict nominal result is inconclusive:** trial 2 sent 59,999 of 60,000
scheduled requests. The driver missed one slot; it did not replay it later.
The report remains `conclusive: false`, with this single reason. We do not
turn this into a passed nominal performance comparison. Across all loads,
209,999 requests were sent and completed, with zero rejections, transport errors,
unexpected responses or outstanding operations. Four additional readiness/probe
invocations explain the upstream total of 210,003 valid requests.

All three trial drains and five cycle drains reached zero for all five real
resource gauges, using the configured 30 s retention TTL. There were no metric
or process-sampling errors. Binary identity, separate process IDs, raw hashes
and sampled server peaks were independently checked.

| Trial | Idle median RSS (MiB) | Peak RSS / VmHWM (MiB) | Requests completed | Server CPU seconds |
|---|---:|---:|---:|---:|
| 1 | 6.13 | 9.12 | 60,000 | 24.89 |
| 2 | 6.12 | 9.10 | 59,999 | 26.10 |
| 3 | 6.07 | 9.02 | 60,000 | 25.22 |

Median peak RSS/VmHWM: **9,539,584 bytes (9.10 MiB)**. Median server CPU time:
25.22 s across the whole sampled trial, including idle/drain. Median trial p50,
p95 and p99 latency: 6.233, 6.676 and 6.894 ms respectively (includes the 5 ms
upstream delay). The five-cycle server peaked at 9,564,160 bytes (9.12 MiB).
RSS includes retained outcomes during load and need not return to cold idle.

Release executable: **7,306,992 bytes (6.97 MiB)**. Two actually mapped shared
libraries total **2,141,232 bytes (2.04 MiB)**, reported separately. No image was
built (`imageBytes: null`). Driver/upstream memory is separate in the raw report.

## Acceptance decision and next budget

M1 demonstrates that a small Rust core is feasible. Accept M1 and proceed with
M2; do not spend another full benchmark cycle trying to erase a single missed
driver slot. Keep this absolute baseline and repeat the protocol against the
completed M2 artifact. No Java comparison was run and no reduction percentage
is claimed. No hard MiB gate is imposed: investigate material growth against
this baseline and attribute it to capabilities, retained data and dependencies.
No optimization is justified by this small-payload run alone.

This Linux x86_64 development host has 40 available CPUs and about 376.56 GiB
RAM, with no finite current cgroup memory/CPU limit; it is not edge hardware.
Other development processes existed, including idle test servers and the
Claude orchestration client; inference itself was remote. There were no
concurrent Rust builds or other application load tests initiated for this run.
This is not a worst-case memory bound: concurrent large response bodies, slow
readers, retained keys, callbacks and retries require M2 tests and explicit
aggregate edge budgets before claiming production edge suitability.

## Reproduction and evidence

```sh
python3 scripts/measure_local.py \
  --binary artifacts/m1-core/nanofaas-control-plane \
  --manifest artifacts/m1-core/artifact-manifest.json \
  --output artifacts/footprint/m1-core-nominal
```

Use a new empty output directory when repeating. The original verified artifact
was built from commit `9e1e5a8ae6af898484fef010c58fb4efccb9c707`, Rust 1.100.1,
release, x86_64-unknown-linux-gnu. Binary SHA-256:
`f7399f98be664ec2a575dcc2748476e887ed9fe3f8fe5c025c45b5a064d855de`.
Local raw evidence: `artifacts/footprint/m1-core-nominal/` (ignored by Git).

| Evidence | SHA-256 |
|---|---|
| report.json | `723ed7d67f4275a01c327b649ad46c1599d58e0592dbedae95a5823cda9cfaf6` |
| raw-samples.json | `94948818e342d874069cca46155330d13791a47ecec2a7358a223e5f684b86e8` |
| raw-load-results.json | `edb2ce5e01e137ea1e672bac5a0a07ad83b66be3d6c45ff8a1cd29f3f9f07561` |
| measure_local.py | `1d816450c5e5a31a52d9da5a076dc5d5a5d5c19c5a7c6d5872ab1b9761fd3d9c` |
| measure_support.py | `2387776b975998136264cbbce887ac71d3b26975f4d1866582a9663dcc03a133` |

Retry/idempotency and a full-port footprint are not measured by this M1 run.
