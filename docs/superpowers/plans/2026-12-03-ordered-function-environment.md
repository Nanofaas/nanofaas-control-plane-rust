# Ordered function environment implementation plan

> **For agentic workers:** Use superpowers:executing-plans for the bounded assignment. DeepSeek implements through the authorized launcher; Codex independently reviews and accepts. User delegation permits routine execution without a planning approval pause.

**Goal:** Preserve function environment insertion order from JSON/YAML input through resolution, responses and catalog reload, before introducing Kubernetes dispatch.

**Architecture:** Use one shared ordered map type for environment fields only. Retain existing sorted maps for headers and deployment metadata, and exact decimal CPU parsing. No provider capability is advertised by this increment.

**Tech Stack:** Rust, serde, existing locked indexmap 2.14.2 with serde support.

**Spec:** `docs/superpowers/specs/2026-12-01-rust-port-design.md`; evidence `docs/reviews/2026-12-03-kubernetes-builders-root-review.md`.

## Global constraints

- SDKs and Java checkout remain unchanged; execution tests are local, no VMs.
- Optional modules remain disabled by default; no Kubernetes dependencies in core.
- Preserve numeric precision, API validation, catalog schema and CPU lexical behavior.
- Enable serde_json preserve_order only on the CLI dependency, preserving its existing parser. Do not enable it workspace-wide, in protocol or in control-plane. Verify Cargo feature unification separately from standalone core builds.
- indexmap is already locked but becomes a core dependency here; record its actual dependency impact rather than claiming zero cost.

## Review focus

- A dependent variable preceding/following its definition must retain that exact input order (Task 1).
- Catalog persistence must not alphabetize a previously ordered map (Task 1).
- CLI generic JSON Value conversion must not discard order before typed parsing (Task 1).
- YAML CPU precision must survive the parser change (Task 1).
- Equal env mappings with different insertion order must retain existing map equality behavior; duplicate keys keep their original position while updating the value (Task 1).

### Task 1: Preserve ordered environments end to end

**Files:**
- Modify `Cargo.toml`, `Cargo.lock`, `crates/protocol/Cargo.toml`, `crates/cli/Cargo.toml`.
- Modify `crates/protocol/src/lib.rs`, `crates/control-plane/src/resolve.rs`, `crates/cli/src/spec.rs`.
- Modify existing tests in `crates/protocol/tests/`, `crates/control-plane/src/catalog.rs` and CLI tests as needed; inspect exact existing test locations before editing.
- Add process regression `scripts/check_environment_order_local.py` using existing local catalog/CLI harness conventions.

**Interfaces:**
- Produce `pub type FunctionEnv = indexmap::IndexMap<String, String>` in protocol.
- Use FunctionEnv in protocol FunctionSpec/FunctionResponse, ResolvedFunctionSpec, CLI Spec/FunctionDetails; JSON shape remains an object.
- Existing `parse_spec(path: &Path) -> Result<Spec, CliError>` remains unchanged externally.

- [x] Add failing tests from raw JSON with env `Z_BASE=value`, `A_USE=$(Z_BASE)`, plus the reversed order; assert key sequence rather than JSON object equality.
- [x] Add catalog save/load, resolver and response serialization checks preserving that sequence. Cover absent/null/empty env without changing validation.
- [x] Add CLI JSON and YAML parsing/submission checks; retain exact CPU values such as `0.1234567890123456789` and existing invalid CPU behavior.
- [x] Add duplicate-key and equality tests for the map contract. Record failing baseline output before implementation.
- [x] Introduce the shared alias and serde dependency, adapting env constructors without changing other maps. Preserve CLI generic JSON object order using its dependency feature; retain the existing parser and CPU lexeme conversion, without a custom Spec deserializer or a second persistent ordering authority.
- [x] Run locked/offline workspace tests, fmt and clippy. Run the new process regression with catalog restart and CLI submission against a local process. Do not equate serialization-only tests with restart tests.
- [x] Root reviews dependency tree, failure behavior and all changed call sites; repeat relevant checks independently, confirm 262 SDK file hashes unchanged, document evidence and commit.

Full provider lifecycle, D23 and Kubernetes resource construction remain separate M4 increments. This task does not claim their completion or a new footprint measurement.

Root review refinement: the first CLI parser rewrite introduced duplicate-key regressions and a custom deserializer. Prefer the standard CLI-only feature instead. Add JSON/YAML duplicate-key regression cases, including overwritten invalid earlier values, and compare the independent 12-case CLI matrix. Standalone core must not enable preserve_order; workspace builds may unify it, so verify both contexts.

Accepted after independent root verification, 2026-12-03; see `docs/testing/m4-function-environment-order-verification.json`. The implementation retains the existing CLI parser using CLI-only preserve_order.
