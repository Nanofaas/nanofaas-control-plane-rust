# Async-queue release diagnostic

The release artifact from `ce33c35386bd41108e723e1354ce2202ad78a949` contains
exactly `async-queue` and no default optional modules. Its executable is
**7,783,176 bytes (7.42 MiB)**, SHA-256
`44730c74ee0d96a5d331fb944792de79320961be31deb794b311e3767ca00860`.
The build driver validated the requested/effective module sets and produced the
manifest; Rust 1.100.1, x86_64-unknown-linux-gnu, rustls. The executable size does
not include shared libraries or distribution/image contents.

All **11 independent process cases passed on this release binary**: queue drain
and readable TTL, D18's two-callback failure, reader caps 1/2, live/settled/gone
replay, queue-full rollback, queue retry independence from the direct cap, terminal
pending-slot reclamation, and DIRECT/SYNC_QUEUE retry refusal. The same release also passed three real Rust SDK cases and three Python SDK
cases with retries, callbacks and keyed replay through the active queue, plus
HTTPS trusted/untrusted/wrong-host cases. All 262 SDK files remain unchanged.
Broader core checks are in the separate [acceptance evidence](m3-async-queue-verification.json).

The queue case holds the first HTTP transport while admitting 16 executions with
approximately 16 KiB input each, concurrency 1, queue size 16, no retry and a 3 s
readable-outcome TTL. After release, all 16 requests complete; execution/input/
waiter/live-record/active-connection/pending-acquisition gauges drain to zero,
and outcomes expire. RSS observations for this one fresh process:

| Checkpoint | RSS bytes | MiB |
|---|---:|---:|
| Before invocation load | 5,898,240 | 5.63 |
| First physical request held, remaining work queued | 6,483,968 | 6.18 |
| After drain and outcome expiry | 6,553,600 | 6.25 |

These are **three checkpoints, not a sampled peak or VmHWM**. They do not prove a
leak or its absence, an aggregate memory ceiling, or a full-port footprint. The
run uses local loopback HTTP on the development host, not constrained edge
hardware. No long soak, TLS under load or providers are covered. D15's existing
limits remain unchanged. Full receipt: [JSON](m3-async-queue-release-diagnostic.json).

## Reproduction

From a clean checkout of the artifact commit with the Rust toolchain available:

```sh
CARGO_NET_OFFLINE=true cargo run -p xtask --locked --offline -- build \
  --modules async-queue --profile release --output artifacts/async-release
python3 scripts/check_async_queue_local.py \
  --binary artifacts/async-release/nanofaas-control-plane
```

Use the current probe, whose generic checkpoint label applies to either dev or
release artifacts; establish the profile from the separately verified manifest.
The recorded run used `artifacts/m3-async-ce33c35/`. No application test ran on
the inference server; no VM, image publication or deployment was needed.
