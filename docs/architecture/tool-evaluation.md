# Tool evaluation — 2026-12-04

Host: x86_64-unknown-linux-gnu, Rust 1.100.1, LLVM 23.1.5, glibc 2.36,
Zig 0.17.1 as C linker. All probes ran locally. Developer tools are outside the
product workspace/dependency graph. Costs below are individual wall-time / peak
RSS observations, not benchmarks or runtime footprint predictions.

| Tool / pinned version | Actual compatibility and cost | Decision and scope |
|---|---|---|
| Cargo metadata/tree (toolchain) | All 14 legal current feature profiles resolve offline; deliberate direct, alias, build and transitive violations detected | Frequent blocking dependency rules; normal+build graph, dev excluded; workspace declarations include dev |
| [archunit 0.0.4](https://github.com/dragonsec-ai/ArchUnitRust) | Builds on toolchain; initial extraction 5.19 s / 37 MiB, 194 nodes, 917 edges | Adopted frequent source-boundary gate, independently checked with 15 fixture tests (v2 re-export guard included); syntax references, not call/type graph |
| [cargo-modules 0.28.0](https://github.com/regexident/cargo-modules) | Source install 120 s / 1.18 GiB; core library analysis 156 s / 1.40 GiB; requires rust-src | Optional targeted semantic review; macro/build-generated fixture edges detected, all-features+cfg-test also detects feature/test edges |
| [rust-code-analysis 0.0.25](https://github.com/mozilla/rust-code-analysis) | Official Linux binary runs; control-plane/src metrics ~0.47 s; valid Rust 2024 let-chain fixture parses; invalid fixture yields ERROR node | Advisory complexity baseline, all syntax cfg branches/inline tests; no expansion, no automatic responsibility score |
| [cargo-deny 0.22.3](https://github.com/EmbarkStudios/cargo-deny) | musl binary runs; host/all-features bans+sources offline passes with duplicate/wildcard warnings | Optional dependency inventory; does not replace exact core feature graph rules; no license/advisory assessment claimed |
| [cargo-llvm-cov 0.9.3](https://github.com/taiki-e/cargo-llvm-cov) | musl binary + llvm-tools-preview; local Zig linker needs opt-in shim; successful unit suite 135 s / 1.25 GiB | Advisory compiled coverage; initial no-default-feature library tests only |
| [cargo-mutants 27.1.0](https://github.com/sourcefrog/cargo-mutants) | Official GNU binary needs newer glibc; source build works (48 s / 399 MiB) | Bounded critical-path probes only; 24-test capacity slice: 2 caught, 2 timeout, 1 survivor; advisory, no mutation score gate |

## Reproduction without private local files

Use the repository's `rust-toolchain.toml`, Cargo/Python 3 on PATH and a working C
linker. Fetch dependencies before offline checks. Install isolated tools outside
the product workspace (for example into `target/architecture-tools`):

```sh
cargo fetch --locked --target x86_64-unknown-linux-gnu
cargo fetch --manifest-path tools/architecture/Cargo.toml --locked
rustup component add rust-src llvm-tools-preview
cargo install cargo-modules --version 0.28.0 --locked --root target/architecture-tools
cargo install cargo-deny --version 0.22.3 --locked --root target/architecture-tools
cargo install cargo-llvm-cov --version 0.9.3 --locked --root target/architecture-tools
cargo install cargo-mutants --version 27.1.0 --locked --root target/architecture-tools
export PATH="$PWD/target/architecture-tools/bin:$PATH"
```

Only install the optional tools for the selected probe. Source installs can be
expensive; release binaries must be appropriate for the host. The evaluated
rust-code-analysis artifact is
`https://github.com/mozilla/rust-code-analysis/releases/download/v0.0.25/rust-code-analysis-linux-cli-x86_64.tar.gz`,
SHA-256 `9ec2a217b8ff191e02dab5d5f2eee6158b63fd975c532b2c5d67c2e6c7249894`.
This is the observed archive hash over HTTPS, not a signature claim. Put its
`rust-code-analysis-cli` on PATH. No global installation is required.

```sh
python3 scripts/check_architecture_dependencies.py --self-test
python3 scripts/check_architecture_dependencies.py --output target/architecture/dependencies.json
python3 scripts/check_architecture_semantic_fixture.py
python3 scripts/architecture_complexity.py
cargo deny --config tools/architecture-deny.toml --target x86_64-unknown-linux-gnu --all-features --locked --offline check bans sources
cargo llvm-cov test -p nanofaas-control-plane --lib --no-default-features --locked --offline --json --output-path target/architecture/coverage.json
```

The deny probe without a target failed offline on uncached wasm crates. The
successful host-target command is deliberately narrower, includes dev dependencies,
and is not an all-platform audit. Duplicate versions and path-only internal crate
wildcards are observations, not grounds for forced dependency unification.

Only when using the affected Zig linker, set
`CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=$PWD/tools/architecture/zig-coverage-linker.py`
and `NANOFAAS_COVERAGE_LINKER` to the actual linker command. The shim translates
Rust's `-u SYMBOL` to the equivalent linker forwarding syntax. The initial
unadapted run failed to link; it produced no accepted coverage result.

## Analysis boundaries and checked blind spots

- Cargo graph checks resolve dependencies, not executable symbol reachability or
  source correctness. Every legal current feature combination is enumerated;
  future features fail inventory until reviewed. Host-only unless `--target` is
  supplied. Tests intentionally may depend on Kubernetes.
- Archunit parses source with all cfg branches combined. Test targets are included
  explicitly; production rules distinguish source components from fixture files.
  It does not expand macros or build output. Initial extraction had 3,954 unresolved
  references (mostly `Self` etc.), zero unresolved explicit crate/super/self paths.
  Such diagnostics are limitations, not evidence that omitted edges are safe.
- The semantic fixture has macro-generated, build-script-generated, feature-only
  and cfg(test)-only calls to a provider. `cargo-modules` core finds the first two;
  all-features + cfg-test finds all four. That fixture does not establish support
  for every proc macro or cross-target configuration in the application.
- Syntax metrics scan `crates/control-plane/src`, including inline tests and cfg
  alternatives. They exclude support/integration files outside src and expanded
  macro/build output. ERROR-node checks detect the deliberate malformed fixture
  and found zero on this source scan; this is not a Rust type check.
- Coverage ran no-default-feature **library unit tests**, including private
  cfg(test) Kubernetes and queue foundations. It excludes integration suites,
  binary/CLI, SDKs and optional-feature coverage. LLVM's report lists 39 source
  files; test-only compiled paths affect the result. Initial totals: 19,481/22,204
  lines (87.74%), 1,748/2,057 functions (84.98%), 22,212/25,141 regions (88.35%).
  No branch-coverage or whole-port claim, and no acceptance threshold.
- The first mutation probe copied ignored local data and used an incorrect filter
  selecting zero tests. Its five reported survivors are **invalid evidence**.
  A bounded clean snapshot and explicit nonempty test listing are required.
  Version 27.1.0 also emitted two struct-field mutations outside the requested
  function regex; never infer tested scope from command flags alone.

Raw logs/DOT/JSON live under ignored `target/architecture-evaluation`; concise
results and executable fixtures are versioned. Regenerate reports for the source
revision under review; do not treat these dated observations as current gates.

## Bounded mutation result

The corrected clean-snapshot probe executed 24 `capacity_generation` tests
(baseline passed), then five mutations in 180 s / 1.39 GiB peak RSS. Two were
caught, two timed out at 30 s, and deletion of `Entry.lifecycle_owned` survived
this selected suite. Timeouts are reported separately, not called assertion kills.
This subset does not establish that the survivor survives the full application
suite. Track the lifecycle-owned transition coverage separately; do not infer a
production bug from this probe. `scripts/architecture_mutations.py` reproduces the
snapshot selection, verifies a nonempty test listing, records actual selected
mutants and returns the tool's nonzero result rather than hiding survivors.

The initial coverage command ran 743 tests successfully, with one ignored.
The syntax baseline comprises 44 files and 2,119 function spaces, with zero
ERROR nodes. Highest cognitive observations: `api::invoke` 85,
`invocation::conclude_attempt` 59, `boot_duration::parse_iso` 44. These identify
review candidates, not an instruction to split parsers or compatibility logic
solely to lower a score.

Follow-up on the survivor: the existing
`capacity::application_metric_tests::generic_path_cells_are_lifecycle_owned_in_every_build`
passes unmutated and catches exactly the `lifecycle_owned` deletion (42 s;
1 baseline test, 1 caught mutation, no timeout). No missing-test claim remains
for that invariant. Reproduce with
`python3 scripts/architecture_mutations.py --lifecycle-only --output target/architecture/mutation-lifecycle`.
The script verifies the tool-selected shard against the actual listed mutation,
not an assumed line number or index. No new runtime/test code was needed.

## Current syntax parser limitation

The later product tree uses `cfg` attributes in locations that
rust-code-analysis 0.0.25 does not parse. A rerun reported 59 error nodes
across `catalog_coordinator.rs` (4), `forecast_selection.rs` (1),
`runtime_config.rs` (1) and `startup_input.rs` (53). These sources compile
in the real Linux feature matrix. The advisory script returns exit
status 1 with an `incomplete` report and relative file paths and suppresses
the rankings in that case. Its valid Rust fixture still produces an
`advisory` report with function metrics. No complexity score is used as
an acceptance gate.
