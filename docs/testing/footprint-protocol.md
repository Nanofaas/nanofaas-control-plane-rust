# Local footprint protocol

Status: helpers, orchestrator and artifact integration accepted. See the
[M1 absolute baseline](footprint-m1-baseline.md), including the explicit
inconclusive nominal-rate result.
See the [design](../superpowers/specs/2026-12-01-rust-port-design.md) for the
acceptance criteria and exploratory nature of numeric budgets.

## Identity and configuration

The benchmark must verify the binary SHA-256 against its artifact manifest
before starting it. Record the Rust commit, lockfile SHA-256, toolchain, target,
release profile, requested/effective modules, dependency features and compiled
TLS implementation. Requested and effective module lists must agree exactly.
Compiled TLS and the HTTP/HTTPS scheme used by the workload are separate facts.

Record the actual server configuration, process arguments, function registration
response, and measurement configuration. A supplied description of limits alone
is not proof that the server used those limits. Use `--dump-config` with the exact startup arguments before each run; see
[verified configuration and metrics](observability-progress.md).

The API server, fake upstream and driver have separate PIDs. Sample server RSS,
kernel VmHWM and CPU from its own `/proc` files. Record CPU affinity, OS, host
memory and available cgroup limits; this development host is not edge hardware.
Include binary and required dynamic-library bytes. An image that was not built
has size `null` with a reason, never zero.

## Workload

Use core without optional modules, explicit experimental in-memory startup,
EXTERNAL mode and `maxRetries: 0`. Keep retry and idempotent workloads for M2;
M1 verifies their explicit refusal separately. The [keyed retry SDK workload](sdk-compatibility-progress.md#keyed-retry-workload-with-the-original-python-sdk)
records a separate M2 measurement with real callbacks and a short configured
retention window.

- Three fresh-process trials; 60 seconds idle before each nominal load.
- 100 offered requests/second for 600 seconds, client concurrency at most 16.
- Function concurrency 16, fixed local upstream delay 5 ms, 1 KiB JSON input and
  output. Record payload and full envelope byte sizes separately.
- Sample RSS every 100 ms. Report sampled peak separately from kernel VmHWM.
- Five load/drain cycles, with actual configured retention TTL and bounded
  deadlines. Correlate memory with live resource owners and retained outcomes;
  RSS need not return to its initial value after allocator warm-up.

An upstream returning the expected output must be verified, not assumed from
HTTP 200 alone. Report the workload generator's connection policy, since fresh
connections and pooled connections are different workloads.

## Counters and validity

`measure_support.run_load` provides these independently visible counters:

| Field | Meaning |
|---|---|
| `offered` | Scheduled arrivals, including those missed by the driver |
| `attempted` | Admitted client operations, including connect failures |
| `sent` | HTTP request writes completed by the client |
| `completed` | HTTP responses read by the client, subject to its body cap |
| `rejected` | 429/503 responses, a subset of completed responses |
| `errors` | Transport/protocol failures, including failed connections |
| `responseErrors` | Other unsuccessful responses, malformed/unexpected output, or body-cap failures |
| `outstanding` | Attempts with neither recorded response nor transport error |

The driver has at most `concurrency` admitted operations and does not queue
unbounded future arrivals. Missed schedule slots are not replayed as a later
burst. A missed offered rate, unexpected response, rejection, transport error,
or outstanding operation makes a nominal comparison inconclusive. Intentional
stress runs report these events as expected stress outcomes, not nominal success.

Keep raw latency and RSS samples in ignored `artifacts/footprint/`, with hashes
and reproduction commands in the final report. Report the three trials and
median, not only the best run. Do not compare with Java until an equivalent
local core/direct configuration has actually been run.

## Verification already performed

Five tests in `tests/test_measure_local.py` use real processes and loopback HTTP:
a 32 MiB child allocation for PID-specific sampling; mismatched binary/module
manifests; a slow rejecting upstream that cannot sustain the offered rate;
connection refusal; and correct versus incorrect successful-response output.
These verify the helpers, not the footprint of NanoFaaS Rust.
