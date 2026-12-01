# M2 Task 4a — bounded durable catalog format and atomic storage

Status: **Task 4a accepted after independent review (2026-12-01). Task 4b (transactional
registry/API/startup integration) is not started.** This delivery adds a
standalone store only. Startup defaults, configuration wiring, registry
mutation, API/PATCH behavior, provider reconciliation and LOCAL execution are
unchanged, so the existing experimental in-memory server still runs exactly as
before. M2 is not complete and no footprint or aggregate-memory claim is made.

## Source oracles

Pinned Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Read directly
for this task: `FunctionCatalog.java`, `FunctionCatalogSnapshot.java`,
`FunctionCatalogProperties.java`, `FunctionCatalogRestorer.java`,
`FunctionRegistry.java`, `RegisteredFunction.java`, `DeploymentMetadata.java`,
`FunctionSpec.java`, `ResourceSpec.java`, `ResourceQuantity.java`,
`FunctionCatalogTest.java`, `FunctionCatalogMutationContractTest.java`,
`FunctionRegistryPersistenceTest.java`, `FunctionCatalogRestorerTest.java`,
`FunctionService.java` and `application.yml`.

The contract manifest already includes the three new oracles added by Codex
(`ResourceSpec.java`, `RegisteredFunction.java`, `DeploymentMetadata.java`) and
the Java-produced p19 schema-1 `catalog.json` fixture. The inventory checker
still verifies all pinned sources against the baseline.
`FunctionRegistryPersistenceTest.java` is **not yet pinned**; Task 4b should add
it because restart/replacement/removal and detached-recovery semantics come from
that test.

## Format and recovery semantics

The on-disk shape is the Java snapshot, not a list of public
`FunctionResponse` records:

```json
{"schemaVersion":1,"functions":[{"spec":{...},"deploymentMetadata":{...}}]}
```

`FunctionSpec` keeps every nullable field and the exact JSON number lexeme
(`serde_json` `arbitrary_precision`, so `0.050` stays `0.050`).
`DeploymentMetadata` preserves requested/effective mode, backend id,
degradation reason, effective endpoint, deployment objects and desired
replicas. A managed DEPLOYMENT record is never converted to EXTERNAL or dropped
by storage, even though this runtime cannot dispatch it yet; Task 4b must make
an unavailable restore explicit.

Java constructor/default semantics are reproduced on load:

- missing/null `deploymentMetadata` → `nonManaged(spec.executionMode,
  spec.endpointUrl)`, including a null execution mode (no DEPLOYMENT default);
- null `deploymentObjects` → `{}`;
- effective DEPLOYMENT with null `desiredReplicas` →
  `max(0, scaling.minReplicas)` when present, else `1`;
- negative `desiredReplicas`, or a replica count outside DEPLOYMENT mode, is
  invalid;
- duplicate names, unknown snapshot/record/metadata fields, unsupported
  schema versions, missing/null required fields, and invalid specs fail.

Spec validation reuses the existing `resolve::validate_spec` boundary; the
catalog does not call `resolve`, so it does not invent resolver defaults
(notably it does not turn a null mode into DEPLOYMENT). Storage accepts LOCAL,
EXTERNAL and DEPLOYMENT schema modes.

### Legacy `resources.requestWithinLimit`

Java's `ResourceSpec` exposes a derived `@JsonIgnore` validation property.
`ResourceSpec` now binds through a strict helper that accepts and discards
exactly `requestWithinLimit` (either boolean value, or any value) while still
rejecting genuine unknown fields, and never serializes it back. Actual
quantities remain the validation source, so `requestWithinLimit: true` cannot
bypass request>limit or `@Digits` rejection. `FunctionSpec` gained `Serialize`
for catalog publication; its wire deserialization and all existing wire tests
are unchanged.

## Limits

`CatalogLimits { max_functions, max_bytes }` is caller-provided and both values
must be non-zero. The store never substitutes a default.

- Load reads at most `max_bytes + 1` bytes with `Read::take` and fails
  `TooLarge` if the file is larger. Filesystem metadata is not consulted, so a
  stale size cannot bypass the bound. A missing file is empty; an empty,
  malformed, unsupported or over-count file is an error.
- The entry limit is enforced **while deserializing**: once `max_functions`
  records are decoded, further array elements are counted with `IgnoredAny`
  and never constructed or validated. This is the Codex private review
  requirement (`entry_limit_stops_decoding_before_constructing_excess_records`).
- Save validates and sorts the candidate, then serializes through a bounded
  writer that stops on the first write exceeding `max_bytes`, before touching the
  filesystem; over-count, over-byte, invalid and zero-limit saves are rejected
  with the existing target byte-for-byte intact.
- `max_bytes` bounds the JSON document, not heap/RSS. Task 4b should pass the
  existing provisional `max_functions` and `max_registry_bytes` policies, or a
  reviewed dedicated catalog-byte limit; the catalog serialization contains
  explicit nulls and recovery metadata, so its byte accounting is not identical
  to the registry retained-byte gauge. No new smaller public key/body policy is
  introduced.

## Atomic publication and the commit boundary

Save order: validate → sort by name (duplicates rejected) → serialize →
create missing parents → create an owned unique temporary in the same parent
(`create_new`, pid + atomic counter, at most 32 collision attempts, no global
lock) → `write_all` → file `sync_all` → rename over the target → parent
directory `sync_all`. Cleanup removes the temporary only on pre-rename failure;
after rename that pathname is no longer owned. Each newly created ancestor
entry is synced in its parent before publication. The target is never
opened for truncation. Newly created directories get 0700 and the temporary
0600 atomically at creation where POSIX; existing parent permissions are not changed. Stray temporaries
from an interrupted process are ignored by load because only the exact catalog
path is read.

`CatalogSaveError` splits the boundary explicitly:

- `Rejected` / `NotCommitted`: the rename did not happen; the previous on-disk
  catalog is intact. This covers validation, limit, serialization, temp
  create/write/sync and rename failures.
- `CommitUncertain`: the rename succeeded but the parent sync failed. The new
  file may exist with uncertain durability. No rollback is attempted and the
  error is not swallowed; Task 4b must fail closed/readiness rather than keep
  serving divergent old memory.

Unit fault injection is thread-local and test-only at `AfterFileSync` and
`AfterRename`; there is no production I/O-trait framework.

## Checks actually run (local, no VM)

- RED before implementation: Codex's `catalog_resource_review` had two failing
  cases rejecting `resources.requestWithinLimit` as an unknown field; after the
  minimal shared binding fix all 4 cases pass (the strict-unknown case was
  already green).
- `cargo test -p nanofaas-control-plane --lib catalog --locked --offline`:
  **24 passed** (21 catalog unit tests + 3 Codex private storage/encoding reviews). The 21
  cover missing file, sorted deterministic roundtrip, a byte-for-byte rewrite of
  a real Java-produced schema-1 snapshot, duplicates, malformed/null/missing
  fields, unknown schema/fields, read/write byte and count limits, zero limits,
  pre-rename rename failure with old target intact and temp cleanup, injected
  file-sync `NotCommitted`, injected post-rename `CommitUncertain`, stray-temp
  ignore, parent creation/permissions, Java metadata defaults, managed-record
  preservation, arbitrary-precision resources, legacy flag handling, and
  LOCAL/DEPLOYMENT schema acceptance.
- `cargo test -p nanofaas-control-plane --test catalog_resource_review
  --locked --offline`: **4 passed** (Codex protocol regressions).
- `cargo test --workspace --locked --offline`: **298 passed, 0 failed, 2 ignored**; including 79
  control-plane lib tests, 54 CLI contract tests (2 ignored), and xtask
  composition/provenance tests; no failures.
- `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`:
  clean.
- `cargo fmt --all`: applied; workspace formatting clean.
- `python3 -I scripts/check_contract_inventory.py --source
  /home/michele/projects/nanofaas`: **40 fixtures, 15 scenarios, 72 keys**
  verified; all pinned source hashes match baseline.
- SDK hashes: **262 checked, 0 changed** against `.local/sdk-before.json`; Java
  checkout has only the pre-existing performance-doc changes.

### Sync evidence

`successful_save_reaches_both_file_and_parent_sync` asserts the test-only
counters placed immediately after the unconditional production `sync_all`
calls, and the failure tests assert that a file-sync fault happens before the
rename and a post-rename fault happens before the parent sync. Both counters
read `(1, 1)` on success and `(1, 0)` on the injected failures. Codex independently traced the local test child with `strace -f -yy -e
trace=fsync,rename,renameat,renameat2`: temporary-file `fsync` → rename →
parent-directory `fsync`, all returning zero. The nested-directory case also
shows successful ancestor syncs before publication. This verifies the actual
syscall path, not survival of a physical power failure. Raw traces remain local.

### Independent review corrections

Two additional regressions first failed against the delivered implementation:
serialization continued traversing beyond the byte cap, and a temporary was
initially readable by other users before chmod. Both now pass: bounded encoding
stops immediately, and Unix creation uses mode 0600. Directory creation uses
0700 without changing existing permissions. Source review also restricted
cleanup to pre-rename failures to avoid deleting a subsequently reused pathname.

The golden snapshot is a historical Java-generated experiment artifact tracked
at the pinned baseline, not a fresh execution of that Java revision. Its exact
source path and SHA-256 are frozen in `tests/contracts/manifest.json`; its use
as a format oracle makes no claim about the experiment's performance result.

## Remaining Task 4b work

- Transactional registry/state integration: serialize snapshot construction,
  blocking `Catalog::load`/`save` in `spawn_blocking`, disk publication and
  visible commit as one owned transaction that outlives a dropped HTTP request;
  shutdown must join pending mutation.
- Startup restore: load with configured limits, make unavailable provider
  records explicitly unavailable (no silent EXTERNAL conversion), preserve
  pending-removal/recovery metadata, and fail closed on `CommitUncertain`.
- API/PATCH/delete reconciliation with generation isolation, no-op current PATCH
  values without write/notification, pending-operation persistence, and
  concurrent distinct registrations surviving restart.
- Real child-process restart, forced pre-rename failure, concurrent updates,
  cancellation, delete during held invocation, and repeated mutation bounded
  memory.
- Decide and document the catalog path/configuration mapping before changing
  startup defaults; the Java default is `build/nanofaas/functions.json`.
- Pin `FunctionRegistryPersistenceTest.java` in the contract manifest.
