# Sync queue release diagnostic

The sync-queue increment is accepted on source
`a78610389e0f7ab6a0288c8995eaf6205ccdb721`, after independent review and the
[source/feature verification](m3-sync-queue-verification.json). Both release
artifacts passed ten local process contracts, the 41-row Binder/four-precedence
startup comparison, three Rust SDK cases, three Python SDK cases with callbacks,
retry and keyed replay, and three HTTPS trust/hostname cases. All 262 original
SDK files remain unchanged.

| Exact modules | Executable bytes | MiB | SHA-256 |
| --- | ---: | ---: | --- |
| sync-queue | 7,874,872 | 7.51 | `3cb5cad3cb272141eaaf7ba0e7b2e18f25330f6e6a91f53978092b19818cf068` |
| async-queue, sync-queue | 7,879,192 | 7.51 | `246ca2de72b7f9d43c5089827a342c3fc456a9f37a4eb70da2dd8466b81ff525` |

`xtask` verified exact requested/effective modules and clean source provenance;
no optional module is enabled by default. Rust 1.100.1, x86_64-unknown-linux-gnu,
rustls. Executable sizes exclude shared libraries, images and distribution files.

## Scoped memory observation

The existing 16-execution queue probe was reused with explicit SYNC_QUEUE,
async capability enabled, admission estimation disabled and max queue wait 10 s.
It holds the first HTTP transport while admitting 16 inputs with a 16 KiB string,
concurrency 1 and queue size 16, then releases the upstream. All 16 outputs match;
execution/input/waiter/physical-pool/engine ownership drains to zero, and readable
outcomes expire after the configured 3 s TTL.

| Artifact | Before load RSS | Held queue RSS | After drain and expiry RSS |
| --- | ---: | ---: | ---: |
| sync-only | 6,017,024 B (5.74 MiB) | 6,787,072 B (6.47 MiB) | 6,848,512 B (6.53 MiB) |
| both modules | 5,861,376 B (5.59 MiB) | 6,463,488 B (6.16 MiB) | 6,516,736 B (6.21 MiB) |

These are three checkpoints from one fresh process per artifact, **not sampled
peaks or VmHWM**, a soak, a memory ceiling or the footprint of the complete port.
Differences between the two runs are not evidence that adding a module reduces
memory. The runs use loopback HTTP on the development host, not constrained edge
hardware. D15's existing limits remain unchanged. The estimator-filter-disabled
load is deliberately a queue retention/drain diagnostic, not throughput-policy
validation; the separate process contracts cover the filter.

Full receipts, exact manifests, script hash, SDK cases and drain values:
[m3-sync-queue-release-diagnostic.json](m3-sync-queue-release-diagnostic.json).

## Reproduction

Build from a clean checkout with the local toolchain available and a fresh output
directory; select either `sync-queue` or `async-queue,sync-queue`:

```sh
CARGO_NET_OFFLINE=true cargo run -p xtask --locked --offline -- build \
  --modules sync-queue --profile release --output artifacts/sync-release
python3 scripts/check_sync_queue_local.py \
  --binary artifacts/sync-release/nanofaas-control-plane
python3 scripts/check_sync_config_local.py \
  --binary artifacts/sync-release/nanofaas-control-plane
python3 scripts/measure_sync_queue_local.py \
  artifacts/sync-release/nanofaas-control-plane
```

The measurement helper was published with this report, after the artifact source
commit. Its bytes are identical to the ignored prototype used for the recorded
runs; when checking out the older artifact source, use the helper from this
report's revision. Original artifacts are retained locally under
`artifacts/m3-sync-a786103-sync-queue/` and
`artifacts/m3-sync-a786103-async-queue,sync-queue/`.

Aggregate metrics/timers, autoscaling and concurrency control remain M3 work.
Public runtime-config HTTP remains M5; private engine hot switching is preserved.
This acceptance does not close M3 or certify full Java-server compatibility.
