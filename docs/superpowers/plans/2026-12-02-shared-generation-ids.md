# M3 Task 3b1 — Shared generation identity allocation

2026-12-02. Accepted after independent review on baseline `73dcfe8` plus the implementation plan.
DeepSeek implements with explicit `xhigh`; Codex independently reviews and verifies.
This task does not depend on pending D17 and must not implement its proposed refusal.

## Problem and decision

The production `Registry` assigns wrapping IDs from a counter copied with every catalog
candidate. The accepted private capacity registry has a separate checked process-wide
counter. Connecting these two components unchanged would leave incompatible identity
sources. First unify **allocation only**, before any physical admission change.

Use one process-wide `AtomicU64`, initially 1, with checked advance and no reuse or wrap.
Both production registry registration/restore and the private capacity foundation call
that allocator. A discarded catalog candidate may consume unused IDs; it must not alter
any live capacity, registry contents or transport ownership. Identity numbers are internal,
not SDK fields or durable catalog values. PATCH preserves identity; DELETE/recreate gets a
new one. Separate registries in the same process cannot mint equal IDs.

Keep this increment minimal: new private `generation.rs` owns the counter and allocator;
leave the existing `FunctionGeneration` type in the test-only scheduler until the production
capacity increment needs it. Do not duplicate the type or introduce a crate, factory,
transaction framework or allocator trait.

## Files and changes

- `src/generation.rs`: private shared checked allocator. A private helper taking an
  `&AtomicU64` may permit exhaustion tests with an isolated local counter; tests must never
  mutate or reset the process-wide counter. Production calls always use the one static.
- `src/lib.rs`: private module declaration and focused test inclusion as needed.
- `src/registry.rs`: remove `next_generation`; register/restore allocate after validation
  and before inserting the record. Candidate clones contain identities, not allocator state.
- `src/capacity.rs`: remove its static counter and delegate minting to the shared allocator;
  preserve all lease, lifecycle, observer and standalone-registration behavior.
- `src/api.rs`: map new `RegistryError::GenerationExhausted` to existing
  `503 SERVICE_UNAVAILABLE`, message `Function generation identifiers exhausted`.
  Startup restore propagates the error before listeners bind. This unreachable-in-practice
  u64 exhaustion guard must not become a configurable limit or a normal refusal policy.
- New focused tests and `docs/testing/m3-generation-ids-progress.md`.

No edits to physical concurrency, invocation admission, catalog transaction ordering,
queue features, SDKs, Java, dependencies, the frozen contract inventory or D17 semantics.
No capacity registry production activation yet. The already accepted NotBlank predicates
remain unchanged. Existing source/readiness/worker/switch root regressions remain intact.

## Tests and acceptance

1. Actual behavioral RED: independent registries and cloned/discarded candidates must not
   reuse identities; the current per-registry counter violates this. Keep checks about
   uniqueness and preserved identities, not incidental consecutive numbers under parallel
   tests.
2. Concurrent allocation is unique and positive. Check exact upper-bound exhaustion with
   an isolated local counter: no wrapping zero and no reused previous identity. Do not
   reset the global counter for testing.
3. PATCH keeps identity; failed candidate/save does not change the live registry identity;
   DELETE/recreate changes it. Reuse accepted catalog/lifecycle tests where they already
   cover behavior, adding only missing assertions.
4. Capacity foundation, engine, worker and hot-switch tests continue to pass. No second
   static or registry-local ID counter remains in the implementation.
5. Root checks final workspace, Clippy, formatting, inventory and SDK hashes; production
   boundary checks use a rebuilt no-feature binary before any metadata feature build.

Report exact commands/results and distinguish pre-fix behavioral failures from compile
errors. Do not call this production capacity integration, module availability, footprint
improvement or M3 completion. The next step installs supplied identities into the shared
capacity authority at committed catalog mutations; D17 still controls initial dispatch
behavior and remains pending until the user answers.

## Acceptance

[Root evidence](../../testing/m3-generation-ids-progress.md): 760 workspace tests passed,
zero failures, three pre-existing ignored, Clippy/fmt/inventory, 262 unchanged SDK hashes,
HTTPS/TLS/CLI/SDK process checks. Allocation is shared; production capacity integration
remains next, with D17 resolved in favor of Java name-based initial admission.
