# M3 build-time OpenAPI composition prerequisite

**Accepted:** independent Codex review, 15 focused/route tests, both Clippy profiles, fmt and 262 unchanged SDK hashes. Current core and metadata documents remain byte-identical. [Evidence](../../testing/m3-openapi-composition-progress.md).

The first usable async module needs the operation overlays already used by the pinned Java plugin. Current native composition merges only distinct paths and schemas. Extend the existing build-time mechanism; keep one final embedded document for every selected feature set.

This assignment is independent of pending [D18](../../reviews/2026-12-02-retry-input-preparation.md). It does not enable async-queue or change invocation behavior. DeepSeek implements with explicit xhigh; Codex reviews and verifies. Ordinary implementation choices are delegated by the user.

## Implementation

1. Extract the existing composition into a build-only helper using existing serde_json and standard collections, directly reusable by a test. No new crate or runtime dependency.
2. Add behavioral tests against the [nine original-composer observations](../../../tools/java-oracles/openapi-composer/README.md). Establish an actual failing test with a compiling baseline for missing overlays and method-level merging.
3. Implement module-ID ordering, allowed fragment roots, path-method merging, component-category/name merging, unique operation IDs and operation-targeted recursive overlays. Preserve original leaf conflict rules; do not introduce a broader validator.
4. Emit one `openapi-composed.yaml` from build.rs and embed it through one include in `src/openapi.rs`. Keep default features empty and current buildable-module guards unchanged.
5. Verify the complete JSON values of current core and core+build-metadata documents remain unchanged. Preserve existing route tests; no weakening of assertions.

Source: plugin v0.1.3, the version pinned by Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; original composer blob `62c8a8f907a0da352f5cdcf2848f0ae36afb578c`. Root executed it with its declared SnakeYAML 2.7 dependency, without stand-ins, then freshly compiled/reproduced all nine cases from the published fixtures. This evidence is not a full Gradle build or server test.

## Files and validation

Authorized implementation: `crates/control-plane/build.rs`, `src/openapi.rs`, one build-only helper, `tests/m3_openapi_composition.rs`, concise evidence documentation. SDKs, Java, invocation code and Cargo feature availability remain unchanged.

After sourcing `.local/toolchain-env.sh`:

```sh
cargo test -p nanofaas-control-plane --test m3_openapi_composition --locked --offline
cargo test -p nanofaas-control-plane --test openapi_routes --locked --offline
cargo test -p nanofaas-control-plane --features build-metadata --test openapi_routes --test build_metadata --locked --offline
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline -- -D warnings
cargo clippy -p nanofaas-control-plane --all-targets --features build-metadata --locked --offline -- -D warnings
cargo fmt --all -- --check
```

Root independently reviews patch semantics, module ordering and both emitted documents, then runs the relevant checks. No full workspace/SDK/TLS rerun is required for build-only composition if runtime dependencies and application code remain untouched. No claim of async delivery, full plugin parity, M2/M3 closure or changed runtime footprint.
