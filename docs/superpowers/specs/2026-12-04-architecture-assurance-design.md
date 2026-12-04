# Architectural assurance during the Rust port

User mandate 2026-12-04: adopt architectural review and reproducible checks now,
incrementally, without a general rewrite. SDKs remain unchanged; execution is
local; runtime dependencies and edge footprint remain explicit constraints.
Routine implementation decisions are delegated. Only material compatibility or
scope changes require another user decision.

## Approach

Combine precise dependency rules, deliberate violation fixtures and code review.
Use Cargo's resolved graph for compiled dependency boundaries; evaluate a Rust
architecture-test library for source-visible module edges. Compare cargo-modules
for semantic exploration. Evaluate complexity, dependency, coverage and mutation
tools in bounded local probes before choosing recurring checks. Do not write a
Rust parser or adopt every available tool as a mandatory gate.

A dependency-only check is too narrow for ownership and lifecycle. A broad
rewrite into traits/crates is unnecessary. The selected incremental approach
keeps concrete components and adds boundaries where responsibilities require
them. SOLID means cohesive responsibilities, substitutable behavioral contracts
where substitution actually exists, small caller-facing interfaces and policy
independent of backend detail. It does not mandate dynamic dispatch or a trait
for each struct. KISS requires explaining why new state, layers and dependencies
are needed and reusing existing ownership mechanisms.

## Initial review and candidate boundaries

The manual review is bounded to crate topology, registry/catalog mutation,
invocation/capacity ownership, HTTP transport, scheduler/controller composition
and private Kubernetes foundations. Large files containing inline tests are not
automatically architectural defects. Record concrete traces, consequences and
priorities separately from stylistic preferences.

Candidate stable boundaries to confirm against evidence:

- Protocol owns serialized contracts, not server/runtime/provider policy.
- Control plane and CLI depend on protocol; neither depends on the other's
  implementation. Build composition (xtask) is not a runtime dependency.
- HTTP handlers decode/encode and call application operations; provider
  resources, clients and watchers remain within backend adapters.
- Catalog owns durable format/storage; coordinator owns serialized mutation
  transactions; registry owns live/recovery records; capacity owns generations
  and physical admission. No second registry or generation authority.
- Invocation owns attempt/outcome flow; HTTP pool owns connections/transport;
  resource leases outlive physical work and release exactly once.
- Pure scheduling/controller calculations must not own orchestration loops.
- Concrete provider composition owns its watcher/pool/resources. The caller's
  catalog transaction serializes lifecycle; no parallel lifecycle mutex.

The final contract must name allowed directions, state owners, extension points
and scoped exceptions. Correct only findings that obstruct upcoming work first;
record the rest with rationale and priority. Separate structural changes from
behavior changes where possible.

## Evidence and enforcement

Precise rules may block. Complexity/coverage start as labeled baselines, not
arbitrary limits. Fixtures must prove positive and negative outcomes, including
aliases, qualified references, cfg(test), optional features, macro-generated
edges, parser failures and empty selectors to expose analysis gaps.

Each report states target, features, source/test/generated-code scope, tool
versions, commands and exclusions. Skipped/unsupported analysis is not success.
Source extraction diagnostics must be surfaced, not silently counted as clean.
No static checker is claimed to prove lock ordering, Drop semantics or lifecycle;
use reviewed invariants and targeted local tests for those.

Version configurations, fixtures, entry commands and concise reports. Commands
must run from an ordinary checkout locally or in CI without .local resources.
Developer-tool dependencies remain separate from product dependencies. Initial
CI support must not require deploying services or exposing credentials.

## Acceptance update

Every DeepSeek assignment names affected boundaries, owned state, extension
points, new complexity/dependency justification and checks. Codex independently
reviews those plus behavior, resource ownership and evidence scope. Passing tests
alone cannot accept a fragile architecture. Exceptions name the rule, exact
scope, reason and removal condition; broad blanket exceptions are not allowed.

The completed D28 behavioral verification (1,031 passed, one ignored) remains
evidence, but architectural acceptance is pending this initial review.
