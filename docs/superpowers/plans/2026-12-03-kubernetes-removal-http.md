# Kubernetes removal HTTP implementation plan

> **For agentic workers:** Use executing-plans for this bounded task. DeepSeek implements through the authorized launcher at xhigh; Codex independently reviews. Routine execution is delegated.

**Goal:** Implement and locally verify the resource-deletion primitive required by approved D23: attempt all three owned resource deletes and return every failure.

**Architecture:** One private test-only KubernetesResourceManager with a concrete kube Client and namespace. Reuse typed k8s-openapi resources. Sequential DELETE HPA, Service, Deployment, matching Java's order; all errors are collected rather than short-circuiting. No trait framework, task spawning or lifecycle state in this layer. The existing owned CatalogCoordinator transaction will eventually own cancellation across the whole operation.

**Tech Stack:** Existing Rust toolchain, kube =5.2.0 with client/rustls-tls/aws-lc-rs only as a dev-dependency; k8s-openapi =0.29.0 v1_33 already test-only. No watcher/runtime feature yet.

**Spec:** Port design; docs/reviews/2026-12-03-kubernetes-partial-deprovision.md (D23 approved); original ResourceManager at 8a681ff4 and PartialDeprovisionException SPI. Fabric8 HasMetadataOperation.DEFAULT_PROPAGATION_POLICY is BACKGROUND; use explicit Background deletion propagation. This is primitive-level implementation, not acceptance of the public D23 lifecycle.

## Required behavior

- Namespace fixed at construction, resource name fn-{function_name}; typed APIs for autoscaling/v2 HPA, core/v1 Service and apps/v1 Deployment.
- Every call attempts all three sequentially, including if first/middle/last or every operation fails.
- Successful DELETE acknowledgement and API 404 count as cleaned for this operation. Do not invent GC waiting/GETs or require resources to disappear before reporting acknowledged success; Java deprovision does not wait either.
- Return a private structured partial result with all failed resource identities and original kube errors. An API error or transport failure means cleanup is uncertain for that resource, not proof it still physically exists. Preserve all failures for eventual operator diagnostics.
- Retrying the same function repeats the three idempotent DELETEs; previously removed resources returning 404 are success.
- No blind retry or auth refresh in this primitive. Later shared client/auth integration must provide its approved one-401-refresh policy. No kubeconfig/token environment discovery in fixtures: use explicit local Config, default_retry=false and finite connection/read timeouts.
- No public feature/capability, registry/catalog mutation or claiming HTTP409/invocation blocking is implemented. No SDK/Java modifications.

## Task

Allowed production candidate files: new crates/control-plane/src/kubernetes_resource_manager.rs (cfg(test)); new tests/support/kubernetes_resource_manager.rs; lib.rs cfg(test) wiring; control-plane Cargo.toml dev-only kube; Cargo.lock. Reuse existing HTTP test infrastructure when practical, otherwise keep one small local fixture with joined shutdown. Do not modify previous builder, protocol, CLI, SDK, root documents or commits.

- [x] Add failing tests against an actual loopback HTTP fixture with request method/path/body recording and independently controlled resource outcomes.
- [x] Implement the minimal concrete deletion manager and explicit partial failure result. Avoid generic providers/callback frameworks, extra per-resource spawned tasks, broad error abstractions or storage of successful response bodies.
- [x] Test all success; all404; failure in first/middle/last; multiple/all API failures; transport failure; one bounded timeout; retry after partial success. Assert all three requests where the server can observe them, exact endpoint namespaces/names and Background deletion body. Verify returned failure identities and underlying status/cause, not merely error count.
- [x] Tests must shut down and join server tasks, use finite deadlines, and prove no calls to provision/reconcile occur during deletion. No VMs/real cluster/inference-host application tests.
- [x] Run targeted tests, isolated core tests, fmt/clippy locked/offline. Normal core dependency tree stays identical to 2805009/3493f3e; SDK262 unchanged. No release build or unrelated matrix.
- [x] Root reviews errors/ownership and tests independently, records scope/remaining integration and commits.

D23 lifecycle still requires unavailable/pending state, generation/listener retirement, 409 mapping, retry DELETE, owned cancellation and catalog-failure reconciliation. Restart recovery must be verified against Java separately; this task must not claim any of those behaviors.

Root acceptance: private method returns Result<(), PartialDeprovision>; finite fixture shutdown surfaces panic and aborts/joins on timeout. Independent core796/1 ignored, all ten HTTP scenarios, fmt/clippy pass, normal core graph/SDK unchanged. Public D23 lifecycle remains open. See docs/reviews/2026-12-03-kubernetes-removal-http.md.
