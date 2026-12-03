# Kubernetes resource builders implementation plan

> **For agentic workers:** Use superpowers:executing-plans for the bounded assignment. DeepSeek implements through the authorized launcher; Codex independently reviews. Routine execution is delegated by the user.

**Goal:** Build typed Kubernetes Deployment, Service and HPA objects matching the original Java construction evidence, without advertising a provider before its lifecycle exists.

**Architecture:** Add one private synchronous builder module, compiled only in tests during this foundation increment. Use k8s-openapi models compatible with the reviewed kube client; keep the dependency test-only until provider integration. Reuse FunctionSpec and ordered FunctionEnv, with no Spring/SPI framework or new crate.

**Tech Stack:** Rust, serde, k8s-openapi =0.29.0 with v1_33; existing local Java oracle at 8a681ff4.

**Spec:** `docs/superpowers/specs/2026-12-01-rust-port-design.md`; original evidence `tools/java-oracles/k8s-resource-builders/`; client decision `docs/reviews/2026-12-03-kubernetes-client-probe.md`.

## Global constraints

- SDKs and Java checkout unchanged; local execution only, no VM or cluster claim.
- No public Kubernetes Cargo feature or capability until provider behavior is integrated.
- No Kubernetes dependency in the normal core graph; k8s-openapi is a dev dependency here.
- No f64 CPU conversion, new decimal library, generic provider framework or fixture rewriting.
- Original oracle inputs bypass API validation; do not broaden public model binding during this task.

## Review focus

- Environment order, reserved names, explicit handler timeout, and null timeout must retain original construction behavior.
- CPU integral/fractional/exponent quantities must be exact; fractional millicores fail explicitly.
- Java isBlank and trim differ from Rust trim; reuse the existing Java blank predicate and trim only U+0000..U+0020 where Java trim is used.
- HPA min=0 starts Deployment at 1 and configures 30-second downscale stabilization; INTERNAL min=0 remains 0.
- Empty optional arrays must match original omitted fields; do not normalize away real mismatches in tests.

### Task 1: Typed private builders with original-fixture comparison

**Files:** create `crates/control-plane/src/kubernetes_resources.rs` and `crates/control-plane/tests/support/kubernetes_resources.rs`; modify `crates/control-plane/src/lib.rs`, `crates/control-plane/Cargo.toml`, `Cargo.lock`.

**Interfaces:** `KubernetesResourceBuilder::new(callback_url: Option<&str>, image_pull_policy: Option<&str>)`; methods `deployment(&FunctionSpec) -> Result<Deployment, BuildError>`, `service(&FunctionSpec) -> Result<Service, BuildError>`, `hpa(&FunctionSpec) -> Result<Option<HorizontalPodAutoscaler>, BuildError>`, `environment(&FunctionSpec) -> Vec<EnvVar>`; `is_headless(&Service) -> bool`. The builder may borrow its settings; namespace is not inserted into resource metadata by Java. Errors remain private and explicit; no HTTP mapping is introduced.

- [x] Add failing tests against the published Java JSONL fixture, reconstructing ordered env from envEntries and exact CPU strings as numbers. Do not copy Java source logic into expected values.
- [x] Account for all 59 fixture rows explicitly. Compare builder JSON objects and array order; binding observations compare deployment and env order, not Java class names. Headless observations use the recorded service as helper input. Match the two precision exceptions with typed Rust errors, not panics.
- [x] Track the one currently unrepresentable raw input: imagepull-blank-trim-duplicates contains a null list element, whereas current Rust FunctionSpec uses Vec<String>. Do not silently drop it or claim full binding parity. Compare the non-null subset separately, label the transformation, and record the unresolved public binding scope. No protocol type changes in this task.
- [x] Add focused cases for null/blank pull policy, Java whitespace versus trim, HPA target signs/overflow/whitespace, CPU trailing zero/exponent behavior and omitted empty arrays. Check Integer.parseInt Unicode decimal behavior with the local JDK if needed; do not reuse Spring's whitespace/hex parser or alter startup parsing in this task.
- [x] Implement typed resource construction and exact quantities, reusing existing helpers and defaults. Add k8s-openapi only as a dev dependency and gate the whole module with cfg(test); no unused production scaffolding.
- [x] Run targeted builder tests, standalone core tests, fmt and clippy locked/offline. Confirm normal core dependencies are unchanged from 4e67123, SDK hashes unchanged, and no new provider capability is exposed.
- [x] Root reviews the diff and fixture accounting, reruns the relevant checks independently, documents accepted scope and unresolved binding cases, then commits.

This increment does not implement resource HTTP operations, watch ownership, image validation/inventory, catalog provider effects, replica routes, autoscaler or D23. Those remain required for M4; typed model version v1_33 is not certification of HPA scale-to-zero support on an actual cluster.

Root verification: 783 passed / 1 ignored, fmt/clippy clean, normal core dependency tree unchanged, SDK262 unchanged. See `docs/reviews/2026-12-03-kubernetes-resource-builders-rust.md`.
