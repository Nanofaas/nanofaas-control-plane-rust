# Working on NanoFaaS Rust

Read `README.md`, `docs/ROADMAP.md` and the design linked there before changing code.

## Scope and ownership

- Use the shared component inventory in `docs/architecture/components.json`. Mandatory and optional features own `api/`, `cli/`, `src/` and `tests/`. Libraries have no CLI. `platform/control-plane/core/http` composes routes and OpenAPI, including bindings from `platform/modules/managed-deployment` when a provider is selected. Run `python3 scripts/check_components.py` in a full checkout.
- Port the control plane, all 13 modules and CLI. Existing SDKs must remain unchanged.
- Treat the sibling Java repository as read-only reference, pinned to the baseline in the design. Do not overwrite upstream work or change its CI.
- The active goal is completion of the full port. For demonstrated Java bugs,
  the user authorizes opening an upstream issue and implementing the corrected
  behavior in Rust; document evidence and the deviation without another routine
  approval. Other material scope/compatibility choices still require a decision.
- Codex owns architecture, milestone acceptance and independent review. DeepSeek via the user-specified Claude launcher implements bounded assignments, with explicit `--effort xhigh`.
- The user has explicitly requested continuous execution and delegated routine decisions. Do not stop after planning or between milestones to request routine approval; continue with the next authorized task. Ask only for a material scope/compatibility change or a genuinely missing authorization.
- Do not infer completion from an agent report. Inspect changes and run the relevant checks.

## Engineering constraints

- All execution tests run locally. Do not create VMs or move application testing to the inference server.
- No default optional modules. Keep heavyweight backend, WASM and CLI dependencies out of the core binary.
- Numeric footprint figures in the design are exploratory. Do not trade correctness or scope for an arbitrary MiB target.
- Bound resource ownership, queues and retained bytes. Preserve timeout, retry, callback and idempotency semantics.
- Never silently accept a feature the current implementation does not support. Label partial milestones and track temporary incompatibilities explicitly.
- No SDK edits, broad rewrites, speculative plugin framework or one-crate-per-module scaffolding without a concrete reason.
- Prefer the simplest implementation that preserves the required behavior and resource ownership. The user explicitly authorizes simplification: reuse existing mechanisms, remove replaced state, and avoid parallel authorities or abstractions for hypothetical needs.

## Architecture and acceptance (effective 2026-12-04)

- Every assignment and review names affected component boundaries, dependency
  directions, state owners, lifecycle/lock invariants and extension points.
  Follow the versioned architecture contract and checks under docs/architecture
  as they are adopted; the initial rollout is tracked in
  docs/superpowers/plans/2026-12-04-architecture-assurance.md.
- Tests passing is necessary, not sufficient. Codex must reject duplicated
  authorities, ambiguous ownership, inappropriate dependencies or unnecessary
  complexity even when behavior tests pass. DeepSeek must justify new state,
  dependencies, traits, crates and abstraction layers.
- Apply SOLID idiomatically: cohesive responsibilities and behavioral contracts,
  with concrete types/enums unless an actual extension/substitution need warrants
  a trait. Prefer KISS and existing ownership mechanisms over a formal hierarchy.
- Precise architecture rules may block. Complexity and coverage are advisory
  baselines until evidence supports a policy; do not invent numeric thresholds.
  Exceptions name an exact rule/scope, reason and removal condition.
- Check the checks with deliberate violation fixtures. Report target/features,
  cfg(test), macro/generated-code scope and extraction diagnostics. Never call
  partial source analysis a verification of the whole architecture.
- Review lock/lifecycle invariants and targeted tests alongside tools. A shorter
  lock scope is not automatically safer; preserve publication ordering and avoid
  speculative catch_unwind/recovery layers without a demonstrated failure path.
- Fix blockers before dependent work; separate refactoring from behavior changes
  where possible, and record other findings with priority and rationale.
- Version configurations, commands and concise evidence usable locally and in CI
  without .local. Keep analysis-tool dependencies out of the product graph.

## Product scope before library parity

- Before assigning library-specific compatibility work, identify the NanoFaaS
  caller/deployment and observable product contract requiring it. Availability
  in Fabric8 alone is insufficient. Prefer existing native Rust client behavior
  where it satisfies that contract; justify adapters and their state/edge cost.
- Follow docs/reviews/2026-12-04-kubernetes-product-scope.md for the current
  Kubernetes priority correction. Do not start OIDC or further auth parity as
  an automatic prerequisite to public-provider integration. This is a sequencing
  decision, not approval to silently remove promised public capabilities.

## Delivery checks

- Consult the current task's plan for verification commands. The local Rust toolchain is installed; source `.local/toolchain-env.sh` when needed. Use locked/offline Cargo checks and the existing local integration harnesses, with no SDK edits or remote application tests.
- Report checks actually run and distinguish mocked contracts from real runtime integration.
- Keep raw Claude transcripts, credentials, local profiles and benchmark artifacts out of Git. Publish concise evidence with artifact hashes and reproduction instructions.
- Do not publish images, deploy, merge upstream changes or modify infrastructure as an implicit testing step.
