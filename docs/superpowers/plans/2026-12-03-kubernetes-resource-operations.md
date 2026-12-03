# Kubernetes resource operations implementation plan

> **For agentic workers:** Follow executing-plans for the bounded task. DeepSeek implements; Codex independently reviews. Routine decisions/execution already delegated.

**Goal:** Complete provision/reconcile/scale/replica-observation operations of the existing private KubernetesResourceManager, enabling later catalog rollback and restore integration.

**Architecture:** Extend the concrete manager; reuse KubernetesResourceBuilder passed by reference to provision/reconcile, existing Client+namespace and deletion failures. Remain cfg(test), no public feature/new dependencies. Use normal Result errors preserving original kube cause and cleanup failures. No provider traits, task spawning or second registry.

**Spec:** Port design, M4 integration plan, original Java KubernetesResourceManager at 8a681ff4, tools/client-probes/kubernetes (accepted scale wire). SDK/Java immutable, tests local/noVM. Public lifecycle/D23/catalog effects and environment patch/auth refresh/watch/pool are NOT implemented in this task.

## Interfaces

Extend manager with `provision(&self, builder: &KubernetesResourceBuilder, spec: &FunctionSpec)` and `reconcile(&self, builder: &KubernetesResourceBuilder, spec: &FunctionSpec, desired_replicas: i32, deployment_objects: &BTreeMap<String,String>)`, returning Result with private explicit errors. Reconcile returns success only after all required operations; canonical namespace/deployment/service map can be assembled by later provider, no new SPI result framework here. Add `set_replicas(&self, function_name: &str, replicas: i32)` and `replica_status(&self, function_name: &str)` returning private `{desired,ready}` status or error. Preserve accepted `deprovision -> Result<(), PartialDeprovision>` and its ten tests.

## Behavior

- Provision builds Deployment/Service before I/O, then GET+POST if absent or JSON Merge PATCH if present, in Deployment/Service/HPA order. HPA strategy creates/patches HPA; other strategies delete stale HPA (404 success). Do not use server-side apply or replace whole resources.
- Existing non-headless Service: DELETE Background, wait for absence (Java deadline30s), then POST. Use a simple bounded GET poll (100ms) under a total30s timeout, with no background task or new watcher dependency. Propagate API errors; no POST before 404. This changes observation mechanism, not public behavior. No public timeout knob solely for tests.
- Provision failure rolls back only resources whose CREATE returned success in THIS operation, independently attempting cleanup and preserving every cleanup error alongside the original cause. Never delete existing patched objects. HPA create is last fallible operation, so no dead HPA-created tracking is needed after its successful return. A timed-out CREATE has uncertain outcome; do not silently claim orphan-free behavior or fix Java ownership semantics speculatively.
- Reconcile validates persisted namespace, deployment and service: nonblank and exactly configured namespace/fn-{spec.name}, BEFORE any network I/O. Use existing java_is_blank. It is not provision: GET Deployment+Service first, leave existing healthy Deployment/headless Service unchanged; create missing pieces. For non-HPA only, set desired replicas if mismatched; for HPA never overwrite existing desired replicas. Missing Deployment uses builder replicas for HPA, desired argument otherwise. Create missing HPA, leave existing HPA unchanged; for non-HPA delete existing HPA. Do not rollback reconcile partial progress; later retry completes it, matching Java.
- Scale follows accepted Fabric8 wire: GET /scale, clear metadata.resourceVersion, set/create spec.replicas, PUT /scale, then GET Deployment. Retain other Scale metadata/status. Each error stops later scale requests. Reuse accepted client probe implementation, not a guessed PATCH.
- Replica status: missing Deployment ->(0,0); absent spec.replicas/readyReplicas ->0; when metadata.generation exists and observedGeneration is absent/stale, force ready0. Reject remaining negative desired/ready like original ReplicaStatus. Do NOT clamp ready to desired here: provider applies min(desired,ready,backends) later. API failures are errors, never fabricated zero availability.
- Valid resolved FunctionSpec is the input domain; preserve existing builder semantics. Missing required internal name/spec may return typed invalid-input/resource errors rather than panic, but do not alter public binding or normalize DEPLOYMENT in this task.

## Files

Modify `crates/control-plane/src/kubernetes_resource_manager.rs`; only necessary helper visibility in `kubernetes_resources.rs` (e.g. hpa_owns_scaling) rather than duplicate policy. Extend/extract existing tests/support HTTP fixture or add `kubernetes_resource_operations.rs` and a small shared fixture plus lib.rs cfg(test) wiring. No Cargo dependency edits expected; no SDK/protocol/CLI/catalog/Java changes. Root owns plans, reviews, roadmap and commits.

## Test and review gate

- [x] Add failing HTTP tests with independent scripted responses and request logs; no mock trait instead of actual kube Client.
- [x] Provision: missing resources POST; existing PATCH; non-HPA stale HPA delete; Service replacement GET/delete/wait404/POST; timeout prevents POST; build failure no I/O; failed Service/HPA step cleans only newly-created resources; cleanup errors do not skip other cleanups; existing patched resources never deleted by rollback.
- [x] Reconcile: invalid/missing/blank/mismatched persisted names yield zero I/O; healthy resources no writes; missing pieces created; non-HPA differing/matching replicas; HPA desired untouched; stale HPA removal; reconcile failure preserves progress for retry.
- [x] Scale: exact GET/PUT/GET, no resourceVersion, absent Scale.spec, error propagation. Status: absent/missing/stale/current generation, negative values, ready>desired retained, API failure distinct from zero.
- [x] Implement using existing typed client/builders, standard errors and finite waits; keep accepted deletion semantics unchanged. Fixture shutdown bounded and joined, failures visible. Long Service timeout test may take30s; do not introduce production flexibility just to shorten a test.
- [x] Run targeted new+deletion tests, full isolated core, fmt/clippy locked/offline, compare normal core dependency tree with `.local/m4-k8s-removal-root-final/core-tree.txt`; SDK hashes unchanged. No release/full matrix unless a new concern requires it.
- [x] Root reviews source+recorded requests, runs independent checks, records remaining integration limits, accepts and commits. Continue with task2 after acceptance, no routine user approval.

Accepted after independent root verification: 827 passed/1 ignored; review and evidence in docs/reviews/2026-12-03-kubernetes-resource-operations.md and docs/testing/m4-kubernetes-resource-operations.json.
