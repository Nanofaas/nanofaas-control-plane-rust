# Module ownership implementation plan

**Goal** — Keep the thirteen public selections and seven CLI extensions aligned with Java. Keep the existing server and CLI as separate Cargo packages.

**Architecture** — Each owner under `crates/control-plane/src/modules` holds its existing Rust contract and implementation, its descriptor, optional CLI sources and OpenAPI fragments. The three providers retain distinct selections under their shared family. Use the existing properties format with an explicit CLI flag. The CLI compiles only its own extension files via Rust path declarations. Do not change server state, locks, lifecycle or protocol.

**Tools** — Cargo, xtask, Python and the architecture suite.

1. In `scripts/check_architecture_dependencies.py` test descriptor identity, feature parity and extension placement. Run `python3 scripts/check_architecture_dependencies.py --self-test` before moving files and confirm the missing owners fail.
2. Relocate descriptors from tests, select CLI features in `xtask/src/modules.rs` and remove the second list in `xtask/src/lib.rs`. Relocate the fragments and update `crates/control-plane/build.rs`, composition tests, route scanner and `scripts/verify-cli-api.py`. Preserve the two offload variants.
3. Extract CLI request handling, diagnostics, usage and parsing into module-owned CLI sources. Keep shared flags, argument dispatch, transport and core commands in `crates/cli/src`. Check isolated features and legacy defaults.
4. Run `cargo test --locked --offline -p xtask -p nanofaas-cli`, CLI all features, composed OpenAPI tests, the three recipe builds, Java HTTP oracle, formatting and `sh scripts/check_architecture.sh`. Compare resolved features and preserve all 36 method/path pairs.
5. Update ownership docs. Review the staged diff and GitNexus graph, commit, push once and open a PR. Follow the six Linux jobs.
