# Preliminary core footprint check — 2026-12-01

This is a short independent preflight, **not acceptance of the nominal footprint
protocol** or a Java comparison. The port is still an experimental M1 subset.

Artifact commit: `9e1e5a8ae6af898484fef010c58fb4efccb9c707`, core without optional
modules, release x86_64 Linux with rustls. The verified executable is
7,306,992 bytes. Existing SDKs were unchanged.

One fresh server, local Python upstream and driver ran as separate processes.
The driver offered 100 requests/s for 10 seconds, with concurrency at most 16.
Each JSON input and upstream JSON output was exactly 1,024 bytes; upstream delay
was 5 ms, EXTERNAL mode, retries zero, fresh client connections. Server RSS was
sampled every 100 ms. This is a development host, not edge hardware.

| Observation | Result |
|---|---:|
| Offered / completed | 1,000 / 1,000 |
| Rejections / transport errors / unexpected responses / outstanding | 0 / 0 / 0 / 0 |
| Initial server RSS | 6,189,056 bytes (5.90 MiB) |
| Sampled peak RSS / final kernel VmHWM | 7,020,544 bytes (6.70 MiB) |
| Server CPU through load and retention drain | 0.45 CPU seconds |

All five real gauges reached zero after the actual 30-second retention:
`execution_store_size`, `execution_in_flight_records`,
`invocation_execution_reservations`, `invocation_canonical_input_bytes`, and
`execution_waiters_retained`. RSS remained at its warm value; zero live owners
is not a promise that an allocator returns all pages to the OS.

The complete protocol still requires three fresh trials, 60 seconds idle,
600 seconds of load, repeated load/drain cycles, host and cgroup metadata,
loaded shared-library accounting and trial medians. These short-run numbers
must not be presented as that benchmark.

Raw local evidence is retained in ignored `artifacts/footprint/preflight/`:

- `report.json` — SHA-256 `e5914cd61366546ad2339000a42242527ebac974f24f83830987755d2d0a6df6`.

- `driver-source.py` — SHA-256 `9602f6a1a7f69d3ca924f6e2dfc4e62621660a012e0504bf5f082f6fb19b2e57`.

The archived driver source was executed as `python3 .local/footprint-preflight.py`; its relative root assumes that location. The upcoming Task 5 harness provides the supported reproduction command for the full protocol.
