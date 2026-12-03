# Kubernetes environment update — bounded implementation plan

DeepSeek implements at xhigh after task1 acceptance; Codex reviews and verifies independently. This is the first half of M4 task2. Shared authentication/client ownership follows as a separate assignment. Continuous execution is authorized.

## Goal and scope

Extend the existing private ResourceManager with `update_pod_environment(&self, builder: &KubernetesResourceBuilder, spec: &FunctionSpec) -> Result<(), ResourceOperationError>`. Reuse the accepted environment builder and concrete kube client. Keep cfg(test), SDKs and Java unchanged. No provider/catalog API, rollout watcher, public feature, or auth refresh in this assignment.

Evidence: original Java `updatePodEnvironment`, and the seven recorded observations in `tools/java-oracles/k8s-environment-update/results.jsonl`; review `docs/reviews/2026-12-03-kubernetes-environment-update-wire.md`. These prove HTTP behavior and final object state against a loopback fixture, not a real apiserver or rollout.

## Behavior

1. Build the desired ordered environment via the existing builder.
2. GET Deployment. Missing is success without writes. If first container env equals desired, success without a second GET or PATCH.
3. Otherwise GET again, preserving Java's fresh read. Propagate disappearance/API/transport failure; do not infer success or create a missing Deployment. Malformed resources lacking spec/template Pod spec/first container return a private typed error rather than panic or silently do nothing.
4. Construct a field-scoped JSON Patch with the second GET's resourceVersion when present. Include `add /metadata/resourceVersion` like the original wire. If fresh environment differs, `add /spec/template/spec/containers/0/env` with the full desired env array replaces an existing field or adds an absent one. If fresh environment is already equal, retain the resourceVersion-only patch observed in Java. Do not patch replicas, sidecars, container images, or the whole containers array.
5. Send PATCH with `application/json-patch+json`; propagate errors. No retries on 409/500/transport, no read-after-write or speculative rollout wait.

The fixed JSON Patch operations need no generic diff engine. Prefer a standard HTTP request through the existing kube Client with the Api resource URL and existing serde_json/hyper types if this avoids new dependencies cleanly. Do not build another HTTP client or hand-code escaping. If a kube helper needs a new feature/dependency, explain the concrete tradeoff before adding it. Resource names are the existing validated-domain fn-name and configured namespace.

## Files and ownership

ResourceManager plus a focused `tests/support/kubernetes_environment_update.rs`, existing shared HTTP fixture only if needed, lib.rs cfg(test) wiring. No manifests/lock changes expected. Root owns plans, review/evidence, commits. Preserve all accepted provision/reconcile/scale/deletion tests.

## Tests and acceptance

- Reproduce the seven original Java scenarios with actual local HTTP: missing Deployment; unchanged env; changed env; missing env; concurrent sidecar/replica changes; env becoming equal before second read; PATCH500/409 (the original fixture combines some scenarios).
- Assert exact request sequence, content type, patch field paths and resourceVersion. Apply emitted patch to the latest fixture object and verify desired env plus unchanged unrelated fields. A narrow test helper can apply only the expected add operations using JSON pointers, asserting the path whitelist; no generic patch implementation needed.
- Include first/second GET failures, disappearance between reads, malformed first and second objects, and missing resourceVersion. No successful mutation on error and no retry.
- Test ordered user env, generated timeout/handler timeout, preserving builder semantics without reimplementing policy.
- Targeted tests first (show failure against missing/stub implementation), then the new suite plus manager regressions. Root independent full isolated core/fmt/clippy, normal dependency graph and SDK hashes; stable source hash before/after checks. No full optional matrix or release benchmark for cfg(test)-only changes.
- Record what is proven and remaining provider/auth/watch/rollout limitations. Continue to shared client ownership after acceptance.

## Acceptance

Accepted after independent root review:840 core tests passed/1 ignored,13 environment tests, typed PATCH response regression corrected against original Java. No dependencies or SDK changes. See docs/reviews/2026-12-03-kubernetes-environment-update.md. Next: shared token-file client ownership, then bootstrap/source selection and native retry policy before public integration.
