# Bounded initial findings and exceptions

Scope: current control-plane lifecycle/admission/transport and private Kubernetes
foundations. Not an exhaustive audit of CLI, every optional module or real clusters.

| ID | Priority / status | Evidence and consequence | Action / removal condition |
|---|---|---|---|
| A1 | Closed | Bootstrap validated bytes then reopened the file; concurrent odd UTF-16 replacement could panic | One captured byte snapshot with native YAML parsing and preserved path rebasing; eight deterministic tests and independent full suite, see bootstrap root review |
| A2 | Closed | The only capacity → invocation edge was the shared InvocationKind enum | Definition moved to capacity; invocation re-exports the same type and retains its private readable policy. No behavior, dependency or state changes; see [review](../reviews/2026-12-04-admission-kind-ownership.md) |
| A3 | Closed | Capacity used controller policy from the module that also contained the governor depending on capacity | Formulas stay in `concurrency_control`. The task lives in `concurrency_governor`, which depends on capacity and policy. The source rule rejects both reverse dependencies. |
| A4 | P2 documented derived-state invariant | Provider settings and pool contain per-pod limits | Keep serialized publication; consolidate only if it removes ownership complexity without stale updates |
| A6 | Closed: subset limitation | Initial capacity-generation subset missed removal of lifecycle ownership | Existing `generic_path_cells_are_lifecycle_owned_in_every_build` catches the exact mutation; focused baseline 1 passed, mutant killed; no new test needed |
| A7 | P2 review on next admission change | `api::invoke` combines ordered Spring-compatible validation, keyed replay/waiter ownership and fresh dispatch branching; `conclude_attempt` combines retry preparation and terminal publication | Consider extracting cohesive keyed/fresh admission operations only with explicit body/guard ownership and precedence tests; do not split solely for metric reduction |
| A8 | Accepted bounded lifecycle exception; revisit dependency upgrade | Tokio 1.54.1 native kill-on-drop leaves a zombie; explicit owned cleanup passes eight frozen executor repetitions and full core suite | One concrete owner transfers a cancelled child to async wait cleanup; no credential buffer, global queue or worker thread. Remove only after a released dependency fix and repeated executor cancellation tests; see exec root review and versioned reap-race probe |
| A5 | Unproven risk, not a requested fix | Hypothesized panic after catalog commit; no reachable panic demonstrated, listener panics already contained | Revisit only with concrete failure evidence; no blanket catch_unwind |
| A9 | P2 cleanup of the optional test composition | Strict Clippy with `--workspace --all-targets` reports 19 unused items and four other warnings in the control-plane test build. The 13 files containing the warnings were unchanged from the release checkpoint when the final OpenAPI change was verified. | Review the unused preview and test-only paths by feature before deleting or narrowing them. Keep targeted tests for live paths. Remove the entry when the full command with `-D warnings` passes. |

A9 follow-up. Matching the private CNI mount check and the slot identity
accessor to their only containerd consumer configuration removed three
unused-item warnings. The strict test build still reports 20 warnings.
Locally, 15 CNI tests passed with default features absent, and 44 tests
passed with the public containerd feature selected, with two native
tests ignored. The public provider also compiled with `protoc` 3.21.12.

The `ed16d6a` rerun reports 17 diagnostics in the default-feature library
test build. The P2P endpoint, gossip and metadata cleanup removed three
control-flow diagnostics. The remaining set has 16 unused-item diagnostics
from optional paths and one argument-count diagnostic. Strict Clippy on the
normal workspace targets passes.

The source checks cover the dependencies described in the versioned rule
table. Their scope is the selected modules and source-visible references.

Private provider public wiring and source refresh are planned port scope, not
architecture defects. Large files containing inline tests are not by themselves
evidence that runtime responsibilities are confused.
