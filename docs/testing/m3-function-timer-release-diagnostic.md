# Timer/profile release diagnostic

Source `4b58f475f2fd7ba78985fbe848ee8154d82df7b2`; clean `xtask` release builds, exact module selections and locked/offline dependencies. Both artifacts pass the independent timer process cases (core 20, both 23); the combined artifact also passes HTTPS 3, Rust SDK 3 and Python SDK 3 with callbacks, retries and keyed replay. All 262 SDK files remain unchanged.

| Modules | Executable bytes | MiB | SHA-256 |
|---|---:|---:|---|
| none (core) | 7,515,480 | 7.17 | `5030816adbd28a50441a4c69007b0cb0a407c869b2b8d0f3d1d10588ae2ccfd5` |
| async-queue, sync-queue | 7,940,408 | 7.57 | `99ff00f3dd2a731381520f89b2ff8909d1d95f963afb52f89ae97c38dd11f6e8` |

## Registration and scrape memory

Each profile uses three fresh local processes, registering 64 inert EXTERNAL functions, then reading one complete metrics scrape in 64 KiB chunks. No function endpoint is contacted. The table gives medians of RSS checkpoints; the scrape column is the median of each run’s maximum observed while reading the response, **not a continuously sampled process peak or VmHWM**.

| Modules | Profile | RSS after registration (MiB) | Max observed during scrape (MiB) | RSS after scrape (MiB) | Scrape bytes |
|---|---|---:|---:|---:|---:|
| core | BASIC | 5.51 | 5.60 | 5.60 | 80,943 |
| core | ADVANCED | 5.94 | 10.67 | 6.05 | 4,840,296 |
| core | SOAK | 5.92 | 10.65 | 6.04 | 4,840,784 |
| both | BASIC | 5.84 | 5.96 | 5.96 | 92,266 |
| both | ADVANCED | 6.36 | 11.13 | 6.47 | 4,887,993 |
| both | SOAK | 6.25 | 11.09 | 6.42 | 4,888,481 |

BASIC remains the default and avoids detailed timer/histogram storage. The detailed profiles export roughly 4.6 MiB for 64 functions in this fixture, versus about 79 KiB for core BASIC. The measurements include that response construction and transfer; they do not establish an invocation workload limit, memory ceiling, soak behavior or complete-port footprint. Executable sizes exclude shared libraries, images and distribution assets. This is Linux x86_64 development hardware, not constrained edge hardware. Small differences between ADVANCED and SOAK runs are not evidence of an optimization.

All 18 raw runs, binary/manifest/script hashes and release checks are in the [receipt](m3-function-timer-release-diagnostic.json). The [implementation review](../reviews/2026-12-03-function-timer-root-review.md) and [development matrix](m3-function-timer-verification.json) describe broader functional verification.

## Reproduction

From this clean source with the local toolchain available, choose a fresh output directory:

```sh
CARGO_NET_OFFLINE=true cargo run -p xtask --locked --offline -- build \
  --preset core --profile release --output artifacts/timer-core-release
python3 scripts/check_function_timers_local.py \
  --binary artifacts/timer-core-release/nanofaas-control-plane --composition core
python3 scripts/measure_timer_profiles_local.py \
  --binary artifacts/timer-core-release/nanofaas-control-plane --composition core
```

For both queue modules replace `--preset core` with `--modules async-queue,sync-queue`, use a different artifact directory and pass `--composition both`. Defaults are 64 functions, three runs and all three profiles. Original artifacts remain locally under `artifacts/m3-timers-4b58f47-core` and `artifacts/m3-timers-4b58f47-both`.
