# M3 build-time OpenAPI composition progress

Status: accepted after independent Codex review and local verification. This
does not deliver the async queue module, enable any new module feature, or
change runtime invocation behavior. `IMPLEMENTED_MODULES` still contains only
`build-metadata`; default features remain empty.

## Authority

The Java contract (`openapi/core.yaml` and each module's `openapi.yaml`) is
authoritative. The Rust fragments carry the same operations, schemas and
descriptions. `scripts/verify-cli-api.py` compares every fragment with the pinned
Java checkout in the Rust CLI API parity job, prints each difference and fails
unless it is one of these, listed there by exact path:

| Difference | Reason |
| --- | --- |
| `InvocationResponse.headers`, `ExecutionStatus.headers` descriptions | Rust lowercases header names (D10) |
| Descriptions in `build-metadata` | They describe the Rust build and the fields that are null without a JVM |
| `X-NanoFaaS-Execution-Node` on 408, one-shot builds | Both servers send it; only Rust documents it |

A listed difference that disappears also fails, so the list stays exact. The
served document no longer carries `x-nanofaas-m1` and `x-nanofaas-m2`: they
described port milestones and had become false. Decisions D10 to D12 are in
[contract-decisions.md](contract-decisions.md).

## What changed

- `crates/control-plane/build_support/openapi_composition.rs` is a build-only
  helper, included through `#[path]` by `build.rs` and by the contract test. It
  is not part of the library module tree and adds no dependency.
- `crates/control-plane/build.rs` now writes exactly one
  `openapi-composed.yaml` for the current selection (core alone, or core plus
  `build-metadata`). It no longer writes per-feature documents.
- `crates/control-plane/src/openapi.rs` embeds that single document with one
  `include_bytes!`, without a `cfg` combination matrix.
- `crates/control-plane/tests/m3_openapi_composition.rs` exercises the helper
  against the nine observations from the pinned Gradle plugin v0.1.3 composer.

## Preserved source semantics

The helper follows the original `OpenApiComposer` source (blob
`62c8a8f907a0da352f5cdcf2848f0ae36afb578c`):

- module ids are applied in sorted order, independent of caller order;
- fragment roots are limited to `paths`, `components`, `x-nanofaas-overlays`;
- paths merge per method: a different method on the same path is allowed, an
  exact method duplicate is rejected;
- component categories and names merge independently, including categories
  other than `schemas`; duplicate `category/name` entries are rejected;
- operation ids must be unique across indexed HTTP methods;
- overlays target an existing `operationId` and apply recursive map patches,
  `null` deletion, leaf replacement, identical repeated leaf writes allowed,
  and disagreeing leaf values rejected;
- conflict detection remains leaf-only, so the original
  `remove_parent_then_child` behavior is preserved rather than replaced by a
  stricter subtree check.

## Tests

The baseline helper reproduced the previous native merge and compiled before
the implementation; its behavioral RED (six failing tests: ignored overlays,
missing method-level merging, missing non-schema component merging) is recorded
locally in `.local/m3-openapi-composer-red.txt`. The implemented helper passes
all six tests; the actual output is in `.local/m3-openapi-composer-green.txt`.

The oracle test reads `cases.txt`, `results.tsv`, `core.json` and the fragment
files from `tools/java-oracles/openapi-composer`, so success/error and the
observed response/method/schema key sets are compared programmatically. A
separate test reverses fragment input order and verifies identical results and
diagnostics. Focused tests also cover non-schema component categories and
multiple operation overlays in one fragment. These are contract checks against
a finite observation set, not a full OpenAPI validator or full plugin parity.

## Verification actually run

All commands were run locally with rustc/cargo 1.100.1 from
`.local/toolchain-env.sh`; raw output is in
`.local/m3-openapi-composer-checks.txt`.

- `cargo test -p nanofaas-control-plane --test m3_openapi_composition --locked --offline` — 6 passed.
- `cargo test -p nanofaas-control-plane --test openapi_routes --locked --offline` — 3 passed.
- `cargo test -p nanofaas-control-plane --features build-metadata --test openapi_routes --test build_metadata --locked --offline` — 1 + 3 passed.
- `cargo clippy -p nanofaas-control-plane --all-targets --locked --offline -- -D warnings` — clean.
- `cargo clippy -p nanofaas-control-plane --all-targets --features build-metadata --locked --offline -- -D warnings` — clean.
- `cargo fmt --all -- --check` — clean.

The emitted documents are byte-identical to the root snapshots:

| Selection | Generated hash | Saved snapshot |
|---|---|---|
| core | `4d287576668abb83e64204c84c436b2df6a28f07a6820d8111ff658fbcbcd32e` | `.local/m3-openapi-before-core.json` |
| core + build-metadata | `8ea566865bafe93ad2de75b75ddfc2a19f5c5980655925bbc1df7d2114b3df68` | `.local/m3-openapi-before-metadata.json` |

## Limits

- No async-queue feature, queued input, retry change, invocation change, SDK
  edit, Java edit, Cargo dependency change, or server runtime composition.
- The helper is not a generic plugin framework and does not attempt full
  OpenAPI validation. Only the finite pinned-composer contract above is
  covered.
- M2 and M3 remain open; no runtime footprint measurement was taken.

## Independent Codex acceptance

Codex reviewed the build helper and added two independent source-contract tests:
operation indexing after all merges remains valid after an overlay changes an
operation ID; an object patch cannot silently replace an existing scalar. Both
passed on first execution; no independent correctness defect or RED is claimed.

Final root checks: 6 composer tests (including programmatic comparison of all
nine original Java observations), 2 independent review tests, 3 core OpenAPI
route tests, and 4 metadata/OpenAPI tests: **15 passed, 0 failed**. Clippy with
all targets and warnings denied passed for core and build-metadata; fmt passed.
All 262 SDK file hashes remained unchanged. Reviewed source hashes were checked
before and after this run. Both emitted documents were independently compared
with the saved pre-change artifacts and remained byte-identical.

The original behavioral RED was independently extracted from the agent's actual
tool result: 0 passed / 6 failed against the compiling old-merge wrapper. The
nine-case loop stopped at its first failing assertion in that RED run; it is
not evidence that all nine cases failed individually. The final GREEN exercises
all nine observations.

No SDK/TLS runtime probes or full workspace suite were repeated for this
build-only change. Existing route tests were not weakened or modified. Exact
source and evidence hashes are recorded in
[m3-openapi-composition-verification.json](m3-openapi-composition-verification.json).

## P2P administration fragment

The [P2P fragment](../../platform/modules/p2p-discovery/openapi/p2p-discovery.json)
uses the seven paths and nine operations from the Java P2P module at
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. The patch schema marks
unknown keys as invalid to reflect the existing settings validator.

The composition test checks all operation methods, the participation states
and status codes, and the absence of the seven paths from the core document.
The fragment is ready for selection when the P2P module is enabled in the
public recipe inventory.

```sh
cargo test --locked --offline -p nanofaas-control-plane \
  --no-default-features --test m3_openapi_composition
```
