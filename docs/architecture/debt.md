# Bounded initial findings and exceptions

Scope: current control-plane lifecycle/admission/transport and private Kubernetes
foundations. Not an exhaustive audit of CLI, every optional module or real clusters.

| ID | Priority / status | Evidence and consequence | Action / removal condition |
|---|---|---|---|
| A1 | Closed | Bootstrap validated bytes then reopened the file; concurrent odd UTF-16 replacement could panic | One captured byte snapshot with native YAML parsing and preserved path rebasing; eight deterministic tests and independent full suite, see bootstrap root review |
| A2 | Closed | The only capacity → invocation edge was the shared InvocationKind enum | Definition moved to capacity; invocation re-exports the same type and retains its private readable policy. No behavior, dependency or state changes; see [review](../reviews/2026-12-04-admission-kind-ownership.md) |
| A3 | P1 structural debt | Capacity uses controller policy; controller module also contains governor that uses capacity | Separate pure calculations from governor orchestration when this boundary is next changed; no new crate/trait required |
| A4 | P2 documented derived-state invariant | Provider settings and pool contain per-pod limits | Keep serialized publication; consolidate only if it removes ownership complexity without stale updates |
| A6 | Closed: subset limitation | Initial capacity-generation subset missed removal of lifecycle ownership | Existing `generic_path_cells_are_lifecycle_owned_in_every_build` catches the exact mutation; focused baseline 1 passed, mutant killed; no new test needed |
| A7 | P2 review on next admission change | `api::invoke` combines ordered Spring-compatible validation, keyed replay/waiter ownership and fresh dispatch branching; `conclude_attempt` combines retry preparation and terminal publication | Consider extracting cohesive keyed/fresh admission operations only with explicit body/guard ownership and precedence tests; do not split solely for metric reduction |
| A8 | P1 bounded lifecycle exception, implementation pending | Tokio 1.54.1 native kill-on-drop leaves a zombie in repeated local exec cancellation tests; preregistered SIGCHLD also fails | Permit one concrete owner transferring a cancelled child to an async wait cleanup task; no credential buffer, global queue or worker thread. Root owns acceptance. Remove only after a released dependency fix and repeated executor cancellation tests; see exec plan and versioned reap-race probe |
| A5 | Unproven risk, not a requested fix | Hypothesized panic after catalog commit; no reachable panic demonstrated, listener panics already contained | Revisit only with concrete failure evidence; no blanket catch_unwind |

A3 is an explicitly tolerated existing cycle, not a general exemption from
source rules. A2 is closed. The initial checker does not claim global acyclicity. A new reverse
edge is not authorized by this scoped observation. Owner: Codex; revisit
before changes to the corresponding admission/controller boundary.

Private provider public wiring and source refresh are planned port scope, not
architecture defects. Large files containing inline tests are not by themselves
evidence that runtime responsibilities are confused.
