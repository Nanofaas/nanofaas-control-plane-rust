# Rust control plane module review

Baseline `8b40522a` and the changes in this review. The inventory is [components.json](components.json).

## Ownership and test evidence

The four mandatory modules and all thirteen selectable modules have implementation, API, tests and a CLI directory. The six features marked `cli=false` have a selection guide and no commands. Libraries are shared dependencies and expose no CLI. Applications compose these contributions.

The table counts source files by directory. Tests include dedicated test sources and fixtures. Inline tests in implementation files do not count as separate files. The API entry points for async queue and Wasm intentionally export no new types.

Peak is the highest estimated decision count for one routine in the component. Use the routine column to locate that code.

The last column counts tests passed by the individual package with `server` and, where supported, `cli`. Workspace and host tests are reported separately.

| Component | Src | API | CLI | Tests | Peak before → after | Current routine | Standalone passed |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| `core-services` | 10 | 12 | 4 | 4 | 69 → 69 | `run_mutation` | — |
| `execution-runtime` | 18 | 1 | 1 | 3 | 31 → 31 | `conclude_attempt` | — |
| `metrics` | 11 | 2 | 1 | 3 | 10 → 10 | `collect` | — |
| `http` | 6 | 1 | 1 | 5 | 93 → 63 | `invoke` | — |
| `async-queue` | 2 | 1 | 3 | 9 | 7 → 7 | `remove` | 4 |
| `autoscaler` | 5 | 1 | guide | 5 | 19 → 19 | `evaluate` | 38 |
| `build-metadata` | 3 | 1 | 3 | 5 | 4 → 4 | `parse_dirty` | 12 |
| `concurrency-control` | 4 | 1 | guide | 6 | 13 → 13 | `govern_once` | 26 |
| `container-deployment-provider` | 10 | 1 | guide | 8 | 30 → 30 | `reconcile` | 7 |
| `containerd-deployment-provider` | 13 | 1 | guide | 12 | 34 → 34 | `apply_scale` | 36 |
| `forecasting` | 10 | 1 | 2 | 8 | 16 → 16 | `from_trace` | 27 |
| `forecasting-wasm` | 3 | 1 | guide | 2 | 10 → 10 | `forecast` | 9 |
| `k8s-deployment-provider` | 11 | 1 | guide | 18 | 16 → 16 | `poll_frame` | 349 |
| `offload` | 43 | 1 | 2 | 13 | 29 → 29 | `valid` | 113 |
| `p2p-discovery` | 30 | 1 | 2 | 10 | 30 → 30 | `parse_request` | 133 |
| `runtime-config` | 5 | 1 | 3 | 6 | 11 → 11 | `apply_admission_patch` | 8 |
| `sync-queue` | 4 | 1 | 1 | 8 | 8 → 8 | `estimate_wait_seconds` | 13 |
| `protocol` | 3 | 1 | — | 4 | 23 → 23 | `parse_nanos` | — |
| `scheduler` | 4 | 1 | — | 12 | 11 → 11 | `switch_to` | — |
| `container-runtime` | 9 | 1 | — | 1 | 11 → 11 | `observe_execution` | — |
| `forecasting-math` | 1 | 1 | — | 1 | 1 → 1 | `update` | — |
| `containerd` | 12 | 1 | — | 5 | 15 → 15 | `resolve_image_user` | — |
| `scalecube-wire` | 8 | 1 | — | 1 | 13 → 13 | `fields` | — |
| `app` | 52 | — | — | 99 | 126 → 126 | `apply_canonical_value` | — |
| `cli` | 5 | — | host | 1 | 105 → 105 | `parse_args` | — |

## Maintainability

| Indicator | Before | After |
| --- | ---: | ---: |
| Nonblank production lines | 86581 | 86435 |
| Routines with bodies | 3617 | 3621 |
| Routines above 15 | 65 | 65 |
| Decisions above 15, summed per routine | 746 | 710 |
| Clone pairs | 27 | 21 |
| Duplicated lines | 501 (0.52%) | 368 (0.39%) |

The excess decision count sums max(0, score − 15) across routines. The cutoff of 15 is descriptive. No enforcement threshold or remediation time is implied. Measurements cover tracked Rust files under `platform/` and `clients/cli/` in both revisions, excluding test directories, fixtures and test source sets. Items directly marked `#[cfg(test)]`, `#[test]` and `#[tokio::test]` were masked. Conditional product paths are counted together, without macro expansion.

Tree-sitter 0.27 with tree-sitter-rust 0.24.2 estimates decisions as one per routine plus conditions, loops, catch clauses, ternaries, non-default case or match arms and short-circuit boolean operators. Recovered trees for 5 files in each revision make these estimates approximate. jscpd 4.0.5 scanned the same inputs with `-m weak -k 80 -l 8 -x 50000 -z 2mb`.

## Findings and follow-up

- The HTTP handler shares fresh admission for keyed and unkeyed calls. Replay still precedes input validation. The guard spans publication, and only keyed sync requests retain readable queued outcomes. The estimate for `invoke` fell from 93 to 63 and for `enqueue_async` from 26 to 20.
- Timer deltas use integer subtraction before conversion. Reset detection remains exact above 2⁵³. Offload rejects malformed URI paths before dispatch.
- The Kubernetes P2P collector test uses the host adapter. Docker tests use the version-only fixture for the default adapter. Missing-provider and failed-pull cases assert their distinct errors and gauge visibility.
- Prioritize the startup property parser, CLI argument parser and catalog mutation coordinator. Keep publication order, cancellation and ownership tests around any changes to the coordinator. Clippy diagnostics fell from 39 to 34 in the default workspace. Strict Clippy with warnings denied still has findings. Examples include the unit error type in `InboundHop::parse` and the ten parameters of the one-shot router.

## Verification

Linux ARM64 with the locked dependency graph. Each row is a separate run. Profiles overlap, so the counts cannot be added to measure unique coverage. Rust line coverage was not measured.

| Scope | Passed | Ignored |
| --- | ---: | ---: |
| Workspace default | 1109 | 8 |
| All 13 standalone packages | 775 | 2 |
| API tests without default, server or CLI features | 15 | 0 |
| CLI with all features | 123 | 2 |
| Docker host and integration tests | 1828 | 34 |
| Kubernetes host library | 1456 | 10 |
| containerd host library | 1082 | 12 |

The host runs enabled both queues, autoscaling, concurrency control, forecasting with Wasm, runtime configuration, build metadata, offload, P2P and test echo, with one backend at a time. The Kubernetes and containerd checks used library tests. External runtime and cluster integration require their own environments.

The architecture check resolved 2,117 Cargo profiles for `aarch64-unknown-linux-gnu` and ran 11 source rules without violations. The extractor reported 17,367 unknown references. This limits conclusions about source dependencies. The build, contract and runtime tests provide separate evidence.

```sh
./gradlew test
cargo clippy --locked --offline --workspace --all-targets --message-format=short
for recipe in cli-core cli-admin cli-offload; do
    ./gradlew assembleRecipeCli -Precipe="recipes/$recipe.yaml"
done
for module in platform/modules/*; do
    test -f "$module/module.properties" || continue
    features=server
    if grep -qx 'cli=true' "$module/module.properties"; then features=server,cli; fi
    cargo test --locked --offline --manifest-path "$module/Cargo.toml" --no-default-features --test api
    cargo test --locked --offline --manifest-path "$module/Cargo.toml" --features "$features"
done
features=async-queue,sync-queue,autoscaler,concurrency-control,forecasting,forecasting-wasm,runtime-config,build-metadata,offload,p2p-discovery,test-echo
cargo test --locked --offline -p nanofaas-control-plane --features "$features,container-deployment-provider"
for backend in k8s-deployment-provider containerd-deployment-provider; do
    cargo test --locked --offline -p nanofaas-control-plane --features "$features,$backend" --lib
done
bash scripts/check_architecture.sh
python3 -m unittest discover -s scripts -p test_components.py
```
