# M2 NotBlank residue progress

Date: 2026-12-02. Status: **bounded implementation evidence, not M2/M3 completion.**
Pinned Java baseline: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Accepted Rust entry
baseline: `d69cf96` (hot switching `a77e7c7` accepted and reconciled plan pushed). Root owns
roadmap, design, plan, oracles and independent verification. No commit/push was made.

Scope: restore pinned Java `@NotBlank` compatibility for the remaining public/core text
validation paths. No queue/runtime/capacity/generation/invocation implementation change, no
SDK or Java edit, no new dependency, Cargo feature or crate, and no global `.trim` sweep.

## Oracle and source basis

The expected rows are the existing pinned Hibernate Validator 9.1.6.Final observations in
`tools/java-oracles/notblank-results.tsv` (15 rows), with provenance in
`notblank-provenance.json` (`outputSha256` matches the TSV). Tests read those rows
programmatically; they do not re-derive implementation ranges.

Pinned source trace:

- `FunctionSpec` declares `@NotBlank String name` and `@NotBlank String image`.
- `FunctionCatalog.validatedSorted` sorts by name, checks duplicate names, then runs
  `validator.validate(function.spec())` for load and save.
- Hibernate `NotBlankValidator` delegates to `String.isBlank`, i.e.
  `Character.isWhitespace` semantics. Java includes `U+001C..U+001F` and excludes
  `U+00A0`, `U+2007`, `U+202F` and `U+0085`; Rust `trim`/`is_whitespace` differs in both
  directions.
- `InvocationController.completeExecution` declares `@PathVariable @NotBlank`; the
  existing callback body binding/parse order is preserved.

## Changes

- New private `crates/control-plane/src/java_text.rs`: the existing Java
  `java_is_whitespace` predicate plus `java_is_blank`. Not public API.
- `spring_number.rs`: re-exports the shared predicate; numeric whitespace removal behavior
  is unchanged.
- `api.rs`: uses the shared predicates; callback execution-id validation now uses
  `java_is_blank` instead of Rust `trim`.
- `resolve.rs`: `validate_spec` uses `java_is_blank` for name and image.
- `catalog.rs`: `require_name` uses `java_is_blank`.
- `registry.rs`: `restore` name prefilter uses `java_is_blank`.
- `scheduler.rs`: duplicate private Java blank/whitespace helpers removed; uses the shared
  predicate. Scheduler Unicode contracts remain unchanged.
- `lib.rs`: private `java_text` module and test-only internal support module wiring.
- New `tests/function_notblank.rs`: oracle-driven registration name/image, callback
  execution-id, LOCAL identity and EXTERNAL registration with exotic image, and durable
  catalog restart.
- New `tests/support/notblank_residue.rs`: oracle-driven resolver, catalog load/save and
  registry restore checks, including nonblank round-trip.

HTTP protocol/media `.trim()` uses remain as source (e.g. content-type normalization);
unrelated backend/reason trims remain unchanged.

## RED and GREEN

Actual RED output was captured before implementation in
`.local/m2-notblank-agent-red.txt` (sha256 below). It is raw Cargo stdout/stderr, not an
inferred result. Before the change:

- resolver name `U+001C` was accepted (expected blank);
- catalog load accepted a `U+001C` name (expected `InvalidFunction`);
- registry restore accepted a `U+001C` name (expected `NotFound`);
- registration name/image `U+001C` returned 201 (expected 400);
- callback execution-id `U+001C` returned 204 (expected 400).

The RED file predates one test-only correction: the durable-restart test initially used
`U+001C + "blank"`, which Java correctly treats as nonblank; it was changed to pure
`U+001C U+001F` before GREEN. The product RED rows above already cover the pure blank case.

GREEN focused results:

- `cargo test -p nanofaas-control-plane --lib --locked --offline notblank`: 3 passed.
- `cargo test -p nanofaas-control-plane --test function_notblank --locked --offline`:
  5 passed.

## Verification actually run

All commands used the inherited local toolchain, locked/offline Cargo and local tests only.

```
cargo test -p nanofaas-control-plane --lib --locked --offline
    -> 400 passed; 0 failed; 1 ignored

cargo test -p nanofaas-control-plane --locked --offline \
  --test invocation_method_validation --test registry_management \
  --test catalog_restart --test callback_review --test retry_callback \
  --test http_method_validation_review --test configuration_inputs_review \
  --test duration_inputs_review
    -> all passed: 6, 12, 10, 1, 13, 2, 9, 5 respectively

cargo test --workspace --locked --offline
    -> 750 passed; 0 failed; 3 ignored (60 suite summaries)

cargo clippy --workspace --all-targets --locked --offline -- -D warnings
    -> passed

cargo fmt --all -- --check
    -> passed

python3 -I scripts/check_contract_inventory.py --source ../nanofaas
    -> verified 40 contract cases, 15 M2 scenarios, 72 configuration keys

python3 -I .local/check_sdk_hashes.py .local/sdk-before.json ../nanofaas
    -> checked=262 changed=0 missing=0
```

The workspace total is the accepted `742` baseline plus the eight new tests (3 internal,
5 integration). No SDK/TLS/CLI process or production boundary build was run here; root owns
those checks after review. No Java server, VM or remote application execution was used.

## Independent root acceptance

The production diff is accepted after independent inspection and checks on the final source.
Root strengthened the durable-restart fixture to use names/images made **entirely** of
Java-nonblank NBSP/figure-space/narrow-NBSP characters, so Rust `trim` would reject the
actual persisted values. Root also added an independent test against all 25 positive
`Character.isWhitespace` codepoints enumerated by JDK25: **all 1,112,064 Unicode scalars**
match, and mixed strings containing a blank character and letters remain nonblank.
The oracle generator/output/provenance are versioned under `tools/java-oracles/`.

Final root checks:

- Workspace: **751 passed, 0 failed, 3 pre-existing ignored**, 60 suites;
  control-plane library: **401 passed, 1 ignored**.
- Clippy all workspace targets with warnings denied, formatting and diff checks pass.
- Inventory: 40 contracts, 15 M2 scenarios, 72 keys; **262 SDK files unchanged**.
- Explicit no-feature core build; HTTPS trusted/untrusted/wrong-host **3 checks passed**.
- TLS handshake and outer function deadline **2 checks passed**, upstream sockets released.
- Unmodified Rust SDK **3 cases passed**; Python SDK **3 cases passed** with retry,
  callback, keyed replay and no replay redispatch.
- CLI real-process **2 tests passed**; metadata/OpenAPI **4 tests passed**.

[Verification record](notblank-residue-verification.json) records final source and local
raw-output hashes. Core debug binary used for the TLS/SDK probes:
`677e38342ab7567147b278fcdb5b2c068237fadba2a255d1f1542c46afbfea71`.
The metadata-feature build ran afterwards. No release footprint or full Java HTTP server
comparison is claimed. The flawed initial mixed-name RED fixture described above is not
counted as a product defect; no additional independent RED was needed for the root's
stronger regression fixtures, which passed the corrected implementation.

## Unresolved mappings / explicit adaptations

- **Null catalog name.** Java `FunctionCatalog.validatedSorted` sorts before validation; a
  null name throws during comparison and is wrapped as a catalog load/save failure. Rust
  keeps its existing non-panic pre-sort rejection (`InvalidFunction` with an empty name).
  The exact Java null-name error text is not claimed. This is a pre-existing adaptation,
  not a new compatibility claim.
- **Duplicate blank names.** Java checks duplicates after sorting and before spec
  validation; Rust's `require_name` prefilter runs before sorting/duplicates. For duplicate
  blank names the reported reason may differ. Existing behavior is preserved; only the
  blank predicate changed.
- **Whole validation framework.** The Rust validator mirrors the constraints exercised by
  this slice; it is not a general Hibernate/Jakarta emulation.
- **Callback order.** The blank execution-id check remains after body read, media check,
  JSON parse and callback-answer parsing, as the existing accepted tests require. The
  pinned HTTP error mapping for these cases is covered by the local server test; no Java
  server was run.

This correction is accepted after independent production-boundary checks. M2/M3 remain
open; no module availability or new footprint result is claimed.
