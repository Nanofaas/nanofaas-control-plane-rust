# M3 Task 3b1 — shared generation identity allocation

Date: 2026-12-02. Status: **bounded implementation evidence, not production capacity
integration, module availability or M3 completion.** Pinned Java baseline:
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Accepted Rust entry baseline: `08fbe34`
(after accepted NotBlank `73dcfe8`). Root independently reviewed and accepted this allocation-only increment; see the
acceptance evidence below.

Scope: unify generation **allocation only**. There is no production capacity activation,
no invocation/queued ownership change, no D17 initial-direct-refusal behavior, no
name-based logical rebinding, no new dependency/feature/module guard and no SDK/Java edit.

## Decision and implementation

One private `src/generation.rs` owns a single checked process-wide `AtomicU64`, initially
1. `allocate()` returns the current value and advances with `checked_add`; at `u64::MAX` it
returns `None` without wrapping or reusing an identity. `allocate_from(&AtomicU64)` exists
only so tests can use an isolated local counter; production always calls the one static.
No second static or registry-local ID counter remains.

- `Registry` no longer has `next_generation`. `restore` and `register` allocate after
  validation and before inserting the record. A cloned candidate contains identities, not
  allocator state; a discarded candidate may burn an unused identity but has no live
  capacity, registry-content or transport effect.
- `CapacityRegistry` removes its private static counter and delegates `mint_generation` to
  the same allocator. Lease, lifecycle, observer and standalone-registration behavior is
  unchanged.
- `RegistryError::GenerationExhausted` maps to the existing `503 SERVICE_UNAVAILABLE` body
  with exact message `Function generation identifiers exhausted`; `Display` uses the same
  message so startup restore propagates it before listeners bind.
- The `FunctionGeneration` value type remains in the test-only scheduler; no production
  type or dead-code blanket allowance was added.

## Actual RED and GREEN

Pre-implementation RED was captured in `.local/m3-generation-ids-agent-red.txt` with
Python `subprocess.run` (raw Cargo stdout/stderr, not inferred). It is behavioral, not a
compile failure:

- independent registries both minted identity `1`;
- two candidates cloned from one registry both minted identity `1`;
- the PATCH and failed-save identity-preservation checks already passed.

Post-fix focused results:

- `cargo test -p nanofaas-control-plane --lib --locked --offline generation_ids`:
  **8 passed** (independent registries, cloned/discarded candidates, concurrent allocation,
  local-counter exhaustion without wrap/reuse, registry+capacity shared source, PATCH
  identity, failed/uncertain save identity, and the existing capacity uniqueness test).
- `cargo test -p nanofaas-control-plane --lib --locked --offline generation_exhaustion_maps_to_service_unavailable`:
  **1 passed**.

The exhaustion test uses local `AtomicU64` counters only. It never mutates or resets the
process-wide counter. It checks exact upper-bound behavior: allocation at `u64::MAX - 1`
returns that value, the counter advances to `u64::MAX`, the next allocation returns `None`,
and the counter stays at `u64::MAX` with no wrap or reuse.

## Verification actually run

All commands used the inherited local toolchain, locked/offline Cargo and local tests only.

```
cargo test -p nanofaas-control-plane --lib --locked --offline
    -> 409 passed; 0 failed; 1 ignored

cargo test -p nanofaas-control-plane --locked --offline \
  --test catalog_generation --test catalog_restart --test catalog_patch_review \
  --test registry_management --test lifecycle_capacity
    -> all passed: 1, 10, 3, 12, 20 respectively

cargo test --workspace --locked --offline
    -> 759 passed; 0 failed; 3 ignored (accepted 751 baseline + 8 new agent tests)

cargo clippy --workspace --all-targets --locked --offline -- -D warnings
    -> passed

cargo fmt --all -- --check
    -> passed

python3 -I scripts/check_contract_inventory.py --source ../nanofaas
    -> verified 40 contract case(s), 15 M2 scenario(s), 72 configuration key(s)

python3 -I .local/check_sdk_hashes.py .local/sdk-before.json ../nanofaas
    -> checked=262 changed=0 missing=0
```

No Java server, VM, remote application execution, production boundary build, TLS, CLI
process or footprint run was performed here; root owns those checks. The concurrent
root-owned oracle files under `tools/java-oracles/` were present in the working tree and
were not modified by this task.

## Independent root acceptance

The allocation-only increment is accepted after source review and independent verification.
Root confirmed that registry register/restore and capacity minting call the same allocator,
with no copied counter in candidate state. No production capacity or D17 admission change
was introduced. Root added a separate startup-restore regression: two restores and the
capacity foundation receive distinct positive IDs, while cloning existing records preserves
those records' identities. This passed without another product correction; no independent
behavioral RED is claimed for that added coverage.

Final root checks on the reviewed source:

- Workspace: **760 passed, 0 failed, 3 pre-existing ignored**, 60 suites;
  control-plane library: **410 passed, 1 ignored**.
- Clippy all workspace targets with warnings denied, formatting and diff checks pass.
- Inventory: 40 contracts, 15 M2 scenarios, 72 keys; **262 SDK files unchanged**, including
  a final hash check after the integration probes.
- Explicit no-feature core build; HTTPS **3 cases**, TLS deadlines/socket release **2 cases**.
- Unmodified Rust SDK **3 cases**; Python SDK **3 cases** with retries, callbacks and keyed
  replay without redispatch.
- CLI real-process **2 tests**, metadata/OpenAPI **4 tests**.

[Verification record](m3-generation-ids-verification.json) records final source and local
raw-output hashes. Core debug binary used before the metadata-feature build:
`dcfa7f0cc9c18fa5a16c538a6288f5d4b1406ac7d14fbf41f97be03a008cec9e`.
The Java checkout retains only its pre-existing performance-report changes.
No new release footprint, full Java server run or production capacity integration is claimed.

## Boundaries and unresolved notes

- **Exhaustion is an unreachable-in-practice guard.** It is not a configurable limit or a
  normal refusal policy. The API mapping is unit-tested directly; the startup path
  propagates the same error through the existing `AppStateError::Registry` conversion
  before listeners bind. No global counter is reset to force an HTTP exhaustion test.
- **No production capacity integration.** The private capacity foundation now shares the
  allocator, but no supplied identities are installed into a production capacity authority
  and no physical admission path changed.
- **D17 remains pending.** Initial direct admission behavior and the name-based
  replacement/immutable-logical-generation distinction are untouched.
- **Identity numbers are internal.** They are not SDK fields, durable catalog values or
  metric labels. PATCH preserves identity; DELETE/recreate allocates a new one.

No M2/M3 completion, module availability, footprint improvement or capacity-integration
claim is made. Root review and independent regression remain required.
