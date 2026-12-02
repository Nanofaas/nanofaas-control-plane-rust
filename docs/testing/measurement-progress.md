# Local measurement orchestrator progress

Status: harness, smoke and M1 absolute feasibility baseline accepted. The full
duration run completed with one missed driver slot: strict nominal comparison
remains inconclusive. See [results and acceptance](footprint-m1-baseline.md).

The exploratory numeric budgets in the design remain references, not gates.

## What the orchestrator does

Before starting anything it verifies the binary SHA-256 against the artifact
manifest and rejects a non-core module profile (`requestedModules` and
`effectiveModules` must both be empty). It also refuses a pre-existing non-empty
output directory, so a previous run cannot be overwritten.

Before the trials, it captures the effective configuration with `--dump-config` using the exact
startup arguments: `--experimental-in-memory --metrics-profile soak
--listen 127.0.0.1:PORT --management-listen 127.0.0.1:PORT`.
The same validated arguments are used for each fresh process. For each trial it:
1. Starts only the supplied binary (never Cargo) and waits for
   `/actuator/health/readiness` with a bounded deadline and child-exit checks.
2. Registers an EXTERNAL function with `concurrency: 16`, `maxRetries: 0` and a
   loopback fake-upstream URL, then captures the registration response.
3. Sends one probe invocation to validate the expected output and record the
   exact response-envelope bytes.
4. Samples server, fake-upstream and driver `/proc` values plus the five soak
   gauges every 100 ms, with phase labels and elapsed timestamps.
5. Runs the fixed-rate workload through the existing
   `measure_support.run_load` helper, which uses one fresh connection per
   request, at most `concurrency` admitted operations and no unbounded queue.
6. Drains for the effective keyless synchronous retention from the config
   dump plus a bounded grace. The adapter accepts both the historical M1
   integer `sync_outcome_ttl_ms` and the precise `sync_outcome_ttl`
   `{secs,nanos}` shape, preserving sub-millisecond precision in the drain
   deadline. All five gauges must read real zero; missing, malformed or
   non-zero values are recorded as inconclusive violations, never as zero.

A separate fresh server then runs the configured load/drain cycles. Owned
children are terminated, waited, then killed only as a bounded fallback. A
failure or SIGINT writes a partial `report.json` with the reason and keeps the
output directory.

## Protocol settings

The nominal defaults are three fresh trials, 60 s idle per trial, 600 s at 100
offered requests/s with client concurrency 16, and five load/drain cycles. The
per-cycle duration defaults to 60 s in this harness; the protocol fixes the
cycle count and TTL-bounded drain, not a per-cycle load length, so the report
records the actual value.

`--smoke` supplies short defaults (one trial, 1 s idle, 2 s load at 10 rps and
concurrency 2, one 2 s cycle, 1 s drain grace). Explicit flags override smoke
defaults. Every report records the actual settings and sets `nominal: false`
whenever the run is shortened or `--smoke` was requested; a shortened run never
claims the nominal protocol.

The workload uses a deterministic 1 KiB JSON input and 1 KiB JSON output. The
report records the exact input payload, invocation-envelope, expected-output
and observed response-envelope byte counts. The fake upstream runs in its own
process bound to `127.0.0.1`, delays 5 ms, rejects anything whose `input` does
not match the raw benchmark input, and returns the expected output.

## Report contents

`report.json` contains:

- copied artifact identity, binary path/bytes/SHA-256;
- distinct real mapped files from `/proc/<server>/maps` (path, size, SHA-256),
  excluding the binary, with total unique library bytes; no `ldd` execution;
- `imageBytes: null` with the reason that no image was built or supplied;
- OS, CPU affinity, host memory and readable cgroup limits, each with a reason
  when unavailable;
- startup arguments, actual config dump, registration request/response,
  workload settings, payload/envelope bytes and process PIDs;
- per-trial idle/load/drain phase timestamps, load counters and latency
  percentiles, drain gauges and violations, and server/upstream/driver RSS
  peaks, kernel VmHWM peaks and CPU deltas;
- medians across trials, cycle results, aggregate inconclusive reasons and
  upstream request/invalid counts;
- raw samples and raw load results in separate files with SHA-256 hashes.

Sampled RSS peak is distinct from kernel VmHWM. RSS is not expected to return to
its pre-load baseline; drain is judged from live owners and retained-byte
gauges. No Java comparison is made.

## Port selection

The server does not log actual addresses when given port 0, so the harness
reserves two loopback ports before startup. A bind race makes the child exit and
the run fails cleanly with a partial report.

## Verification performed

```sh
python3 -m py_compile scripts/measure_local.py tests/test_measure_orchestrator.py
python3 tests/test_measure_orchestrator.py
python3 tests/test_measure_local.py
```

The new suite has seven tests: invalid artifact refusal before any process or
output, non-core module refusal, non-empty output refusal without overwrite,
child exit before readiness with cleanup and failed report, SIGINT cleanup with
a partial report, a complete smoke run asserting exact short settings and real
zero-gauge drain, and non-zero/malformed gauge handling. The five existing
helper tests remain green. These are fixture/mocked contracts; they do not prove
the Rust binary's footprint.

## Real Rust reproduction

After the Task 4 artifact builder is accepted, run a smoke first:

```sh
python3 scripts/measure_local.py \
  --binary artifacts/m1-core/nanofaas-control-plane \
  --manifest artifacts/m1-core/artifact-manifest.json \
  --output artifacts/footprint/m1-core-smoke \
  --smoke
```

Then the nominal protocol into a new output directory. Keep raw artifacts under
the ignored `artifacts/footprint/` tree and publish hashes plus reproduction
commands. A shortened run must not be presented as the nominal measurement.

## Independent review corrections

Seven additional regressions in `tests/test_measure_review.py` verify sampler
thread lifecycle, recovery from malformed HTTP metrics responses, non-finite
metric rejection, missing-series detection, real cgroup membership, unknown
library sizes and propagation of report write failures. All 19 measurement
helper/orchestrator/review tests passed after corrections. Process sample loss,
metric errors during cycles and truncation now make a run inconclusive.
Cgroup values describe current membership, with readable ancestor limits
recorded separately; mount-root limits are not substituted for membership.
JSON output rejects non-finite numbers, and failed output writes cannot return
a successful process exit.

## Real Rust smoke acceptance

The command above completed successfully against the verified release artifact
at source commit `9e1e5a8ae6af898484fef010c58fb4efccb9c707`. One trial and one cycle
each completed 20 of 20 requests, with no workload errors or sampling failures.
Both actual 30-second retention drains reached zero for all five gauges.
The report says `nominal: false`, `status: completed`, `conclusive: true`.
Raw sample and latency hashes were independently recomputed and matched.

The observed trial peak RSS and VmHWM were 6,529,024 bytes (6.23 MiB).
The two loaded shared libraries totalled 2,141,232 bytes (2.04 MiB), separate
from the 7,306,992-byte executable. These smoke values must not be presented as
the full protocol. Local evidence: `artifacts/footprint/m1-core-smoke/`.
Report SHA-256: `f099aa744ca8cc2bdd875e0077d3b2708dc5923a58e43ad7de54ed921ad09ef5`.

Subsequent reports also record hashes of both measurement source scripts so
that the harness used for a run remains identifiable after later changes.
