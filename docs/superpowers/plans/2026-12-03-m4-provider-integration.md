# M4 provider integration — resumed execution plan

> DeepSeek implements bounded tasks via the authorized launcher at xhigh. Codex owns design, review, independent local checks and acceptance. Continuous execution is authorized; no routine milestone approval pause.

**Goal:** Turn the verified Kubernetes foundations into a usable optional provider, including approved D23, then complete the other deployment providers and provider-dependent autoscaler work.

**Architecture:** Reuse the existing resource builders, concrete resource manager, generation/capacity ownership and owned catalog transactions. No parallel registry or generic provider framework. Keep provider dependencies outside the normal core. SDKs immutable; Java reference 8a681ff4 for provider, earlier accepted core references unchanged. All execution tests local; no VM.

**Current accepted checkpoint:** 2026-12-04 private provider D25/D27, bootstrap D26/D28, source-backed 401 refresh and proactive >60-second refresh; 1,087 core tests passed/1 ignored. Architecture v2 gates pass. Exec integration including D29/Java #303 is next; OIDC, complete environment/header behavior and public lifecycle remain open. No user decision is pending.

## Ordered tasks and gates

1. **Resource operations:** provision, reconcile, scale and replica status. Existing objects survive restore, only acknowledged newly-created objects are cleaned on provision failure, Service replacement waits for absence. Gate: recorded local HTTP interactions and error/rollback cases, core/fmt/clippy, no normal dependency growth.
2. **Environment updates and client ownership:** field-scoped patch preserving sidecars/replicas; shared client configuration/TLS and one coalesced 401 refresh. Gate: original Java wire/source evidence plus local HTTPS/HTTP fault tests; preserve verified Java management POST retries with bounded attempts and cancellation.
3. **EndpointSlice watch and ordinary Pod pool:** compact per-slice state, union/dedup/ready filtering, relist410/backoff/drop, round-robin per-pod/global limits and generation-fenced target ownership. Gate: cancellation/races, no retained full-object store, physical attempt releases before outer capacity wake.
4. **Provider/catalog/API integration:** DEPLOYMENT scaling normalization, register/restore/update/scale/remove, rollback and D23 pending-removal409. Reuse owned catalog transaction; provider I/O outside registry locks. Gate: public API + persistent restart + caller disconnect + partial cleanup/retry + re-registration generation tests. Expose optional feature only when coherent lifecycle works.
5. **Autoscaler and end-to-end acceptance:** integrate replica observation/forecast/control loops, CLI/provider contracts, optional-feature matrix and SDK consumers. Measure release binary/RSS and retained-state behavior under local load; label fake cluster limitations.
6. **Other providers and remaining modules:** local container/containerd (real runtime only if available), then M5/M6 tasks from roadmap. Reuse proven lifecycle and keep unavailable capabilities explicit.

Do not confuse a private test foundation with an enabled module. D23 is approved, but public pending state/409 and complete restart reconciliation remain open until task4. The Java catalog probe proves only durable recovery record plus volatile removal marker.

## Earlier accepted increments

Task1 accepted after independent review:827 core tests passed/1 ignored,31 operation scenarios, no dependency or SDK changes. Task2 environment update accepted:840 core tests passed/1 ignored,13 focused tests, no dependencies/SDK changes. Contract in the bounded environment update plan `2026-12-03-kubernetes-environment-update.md`; original Java wire evidence is published. Shared token-file client and management send/header retries are accepted foundations (878 core tests/1 ignored). Bootstrap/source selection, inline kubeconfig refresh, complete body/timeout semantics and watch integration remain gates before public integration. Existing accepted work is not repeated unless changed or required for regression coverage.


## Supervision checkpoint

| Step | State | Evidence / next gate |
|---|---|---|
| Resource operations | Accepted |3a386c7;827 core tests/1 ignored; root corrected absent-replica handling and removed dead rollback state. |
| Environment PATCH | Accepted |3f59475;840 core tests/1 ignored;13 environment tests, typed response decoding checked against original Java. |
| Shared token-file client | Accepted private foundation |852 core tests/1 ignored;12 HTTP tests; coalescing, replay ownership, auth precedence and concurrent progress verified. Bootstrap/TLS remain open. |
| Management retry policy | Private send/header foundation accepted |878 core tests/1 ignored;26 focused tests; D24 wait verified. Original Java body-failure boundary established in778f244: truncated201 and invalid Deployment JSON fail without retry; Both Rust body regressions passed in2c3dbd9; full timeout mapping remains open. |
| Bootstrap / credential sources / TLS | Private source/bootstrap/401/proactive foundations accepted | A1/D26/D28 plus retained endpoint/CA/mTLS, pinned context and source transitions; 1,087 core tests/1 ignored. Exec/OIDC and environment/header completeness remain open. |
| EndpointSlice watch / ordinary Pod pool | Private watch and ordinary pool foundations accepted |910 core tests/1 ignored; compact state, relist/cancellation and paced EOF. Full Fabric8 recovery mapping remains a public gate. 925 core tests/1 ignored after pool; generation/physical transport integration remains open. |
| Provider/catalog/API and D23 | Planned |Owned transaction, removal pending409, retry cleanup, restart and generation lifecycle; then expose optional provider. |
| Autoscaler / feature matrix / footprint | Planned |Provider integration first, then local end-to-end checks and measured optional-module costs. |

SDKs remain unchanged. No VM or remote application test is used. D24 is implemented in the private client foundation; D23 also remains a public-lifecycle integration task. The source and runtime probes distinguish native Kubernetes management retries from function-invocation dispatch retries.

## Historical checkpoints

The entries below record prior dispatches; the current checkpoint above supersedes
old pending-decision/next-task wording.

Next bounded implementation: fast empty-watch recovery after private ordinary pool acceptance. Bootstrap/auth-source evidence and complete watch-recovery mapping proceed independently; bootstrap and timeout semantics remain required before exposing the provider. This ordering advances task3 without claiming task2 publicly complete.

Original [ordinary Pod pool plan](2026-12-03-ordinary-replica-pool.md) is now accepted privately. Six Java in-process ownership scenarios replayed locally from seven unchanged classes; no HTTP/provider integration claim.

Watch private foundation accepted: [root review](../../reviews/2026-12-03-kubernetes-endpointslice-watch.md). Ordinary pool is also accepted below. Root independently resolves bootstrap and full watch-recovery mapping before public task4; neither accepted private foundation implies those gates are closed. Both original Java body-failure cases now have passing Rust HTTP regressions; full timeout mapping remains open.

Ordinary pool private foundation accepted: [root review](../../reviews/2026-12-03-ordinary-replica-pool.md).925 core tests/1 ignored; no dependencies or SDK changes. Next close the proven fast-empty-watch recovery gap while root refines bootstrap/timeouts, then connect the provider lifecycle.

Previous dispatch, now accepted privately: [fast empty-watch recovery](2026-12-03-kubernetes-fast-empty-watch-recovery.md), preserving the three original Java recovery controls through the native watcher and a bounded observer-scoped signal. No public capability or broad watch-protocol replacement.

Bootstrap evidence now includes [11 Java and 6 native Rust selection cases](../../../tools/java-oracles/k8s-kubeconfig-selection/README.md).
D26 selected-context validation is proposed, not approved; D25 label-move
notification remains pending. Continue unrelated work without assuming either.
The [original request-timeout proof](../../../tools/java-oracles/k8s-request-timeout/README.md)
distinguishes header deadlines/retries from body completion. Next client task
must preserve this boundary instead of applying an overall operation timeout.

Queued independently of pending compatibility decisions: [management timeout boundary](2026-12-03-kubernetes-management-timeouts.md), after watcher acceptance. Preserve header-only deadlines, retry classification and streaming ownership before bootstrap/provider wiring.

Fast-empty-watch increment accepted after root run49832:942 core tests/1 ignored, normal graph/SDK unchanged. Current next dispatch: management timeouts; bootstrap D26 and D25 remain pending user decisions.

Bootstrap refresh evidence: [four original Java source-change cases](../../../tools/java-oracles/k8s-auth-source-refresh/README.md) prove kubeconfig/service-account re-evaluation on401, empty-token no replay and malformed refresh failure. Preserve original endpoint; proactive refresh/context/plugin cases remain separate. Do not pin the initial credential source kind.

Management timeout boundary accepted privately:955 core tests/1 ignored, no dependency or SDK changes. [Review](../../reviews/2026-12-03-kubernetes-management-timeouts.md). Next compose resources/watch/pool behind the private provider boundary while bootstrap decisions remain pending; public enablement still requires both lifecycle and bootstrap gates.

Current bounded dispatch: [private provider composition](2026-12-03-kubernetes-private-provider.md), reusing accepted resources/watch/pool with an explicit client. D25/D26 remain pending; public lifecycle/bootstrap gates remain open.

Current dispatch after private provider acceptance: [bootstrap source selection](2026-12-04-kubernetes-bootstrap-sources.md). D25/D26/D27 all approved on2026-12-04; D25/D27 accepted in private composition, D26 implementation next. Earlier pending-decision entries above are historical checkpoints.

Next bounded work: [credential source refresh](2026-12-04-kubernetes-source-refresh.md), with architecture/ownership review before code acceptance. Bootstrap A1 is closed; no pending user decision for D26/D28.

Current next work: exec source integration with corrected credential diagnostics
([D29 / Java #303](../../reviews/2026-12-04-exec-credential-logging.md)).
The [private executor is independently accepted](../../reviews/2026-12-04-kubernetes-exec-root-review.md)
with 1,111 passing core tests and one ignored. DeepSeek is implementing Task 2
of the [bounded executor plan](2026-12-04-kubernetes-exec.md): bootstrap/refresh
integration, still private and without public provider activation.
The subsequent auth-provider scope has a [source review](../../reviews/2026-12-04-auth-provider-source-scope.md),
not runtime acceptance. Proactive refresh is
accepted ([review](../../reviews/2026-12-04-kubernetes-proactive-refresh-root-review.md));
do not repeat the already-accepted bootstrap/refresh work.
