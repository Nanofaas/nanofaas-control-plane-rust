# M2 Task 4 — bounded durable catalog, registry/API/startup integration

Status: **Tasks 4a and 4b accepted after independent Codex review (2026-12-01).** M2 is not complete and no footprint or aggregate-memory claim is
made. LOCAL identity dispatch and restore were subsequently accepted in [Task 5a](local-progress.md). Provider application/reconciliation (M4), the
replica routes and the asynchronous queue remain unimplemented and explicitly
refused.

Task 4a delivered the standalone bounded storage format. Task 4b wires it to
the registry, mutation API (including PATCH), configuration and process
startup/shutdown. The process now restores the durable catalog before binding
either listener; `--experimental-in-memory` remains an explicit volatile test
mode that never opens or writes a catalog file.

## Source oracles

Pinned Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Read directly
for this task: `FunctionCatalog.java`, `FunctionCatalogSnapshot.java`,
`FunctionCatalogProperties.java`, `FunctionCatalogRestorer.java`,
`FunctionRegistry.java`, `RegisteredFunction.java`, `DeploymentMetadata.java`,
`FunctionSpec.java`, `ResourceSpec.java`, `ResourceQuantity.java`,
`FunctionCatalogTest.java`, `FunctionCatalogMutationContractTest.java`,
`FunctionRegistryPersistenceTest.java`, `FunctionCatalogRestorerTest.java`,
`FunctionService.java` and `application.yml`.

The contract manifest includes the three oracles added by Codex
(`ResourceSpec.java`, `RegisteredFunction.java`, `DeploymentMetadata.java`), the
Java-produced p19 schema-1 `catalog.json` fixture, and the Task 4b oracles
(`FunctionRegistryPersistenceTest.java`, `FunctionCatalogRestorerTest.java`,
`FunctionCatalogMutationContractTest.java`, `FunctionServiceTest.java`,
`FunctionGenerationTest.java`, `GenerationLifecycleTest.java`,
`FunctionControllerTest.java`, `GlobalExceptionHandlerTest.java` and the other
recovery/controller sources). The inventory checker verifies all pinned sources
against the baseline.

The final independent review also froze:
`FunctionRemovalPendingException.java`, `FunctionRestoreGate.java`,
`FunctionOperationLocks.java`, `FunctionApplicationPendingRecoveryTest.java`,
`FunctionRestoreRetryTest.java` and
`platform/libs/common/src/main/java/it/unimib/datai/nanofaas/common/model/ConcurrencyControlConfig.java`
(the PATCH control-block normalization source). All are pinned in the manifest.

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

## Task 4b integration — independently accepted

### Configuration and path mapping

- Default path is the Java `nanofaas.registry.path` value,
  `build/nanofaas/functions.json`, resolved relative to the process working
  directory.
- `NANOFAAS_REGISTRY_PATH` maps to the same setting when `--catalog-path` is
  absent; the command-line flag wins over the environment (Spring command-line
  precedence). Both are catalog configuration, not general Spring emulation.
- `--catalog-max-bytes` is a positive provisional bound (default 8 MiB) on the
  serialized JSON document. It is separate from `max_registry_bytes` because the
  snapshot carries explicit nulls and recovery metadata and serialized bytes are
  not a heap/allocator measurement.
- `--experimental-in-memory` is an explicit volatile test mode. It never loads
  or writes the catalog file and rejects an explicit `--catalog-path` or
  `NANOFAAS_REGISTRY_PATH`. Existing in-memory tests keep explicit mode, so no
  test implicitly populates the repository's default catalog.
- `--dump-config` validates and prints the effective configuration, including
  `catalog_path` and `catalog_max_bytes`, without binding ports or reading the
  catalog. Other `NANOFAAS_*` runtime inputs remain rejected; broader
  environment/property compatibility remains Task 5.
- The mandatory volatile startup gate was removed only after the real
  child-process restart and failure tests below passed. Persistent mode is now
  the default.

### Startup restore

- The catalog loads in `spawn_blocking` before either listener binds. Missing
  files are an empty catalog; malformed, unknown-schema, over-count and
  over-byte catalogs fail startup with no listener served.
- EXTERNAL records restore as available. A managed DEPLOYMENT record stays an
  unavailable recovery record with the Java missing-provider message; a
  DEPLOYMENT record without a backend is also unavailable. LOCAL and
  unspecified-mode records were kept unavailable in Task 4b. Task 5a makes valid LOCAL records available; unspecified-mode records remain unavailable.
  No managed endpoint is rewritten as EXTERNAL.
- Unavailable records are hidden from public get/list, reserve their names and
  answer invoke/register/PATCH with `409 FUNCTION_APPLICATION_PENDING`. The
  reason is bounded to 512 characters like Java `FunctionApplicationState`,
  while the complete backend id and deployment objects stay in the durable
  record.
- Unavailable recovery records count toward `max_functions` and
  `max_registry_bytes`; startup fails if the restored registry exceeds either
  budget. DELETE of a managed recovery record whose provider is unavailable
  returns 503 and retains the record so cleanup can be retried; it is never
  forgotten. Non-managed unavailable records (unspecified mode; also LOCAL before Task 5a) can be deleted
  because they own no provider resource.

### Owned mutation transaction

- `CatalogCoordinator` accepts a bounded number of mutations (8). Each accepted
  mutation is an owned Tokio task holding one boxed parsed command. The task
  clones the registry snapshot under the registry lock, releases the lock,
  performs `Catalog::save` on `spawn_blocking`, and only then swaps the clone
  into the visible registry. The HTTP caller awaits a oneshot result; dropping
  the caller does not cancel the owned task.
- Mutations are serialized by an async mutex. Completed task handles are reaped
  on the production mutation path, so sequential churn does not retain a task
  backlog. Shutdown closes admission and joins every accepted task; a task panic
  is reported.
- `Rejected`/`NotCommitted` leave the old durable catalog and visible registry
  intact and answer 503. `CommitUncertain` (rename succeeded, parent sync failed)
  marks the coordinator failed: the visible registry is not swapped, readiness
  is DOWN, and later mutations, function reads and invocations (including a
  request that started reading its body before the failure) answer 503. No
  rollback is reported.
- DELETE retirement of waiting retries is part of the owned delete transaction,
  after the durable and visible commit, so a cancelled DELETE caller cannot leave
  a retry waiting. A no-op PATCH returns without a save or notification.

### PATCH

Only `concurrency` (>=1), `timeoutMs` (>=1), `maxRetries` (>=0) and
`concurrencyControl` are accepted; unknown/immutable fields are rejected with
400. Nulls preserve the current values. `concurrencyControl` replaces the whole
block while retaining the other scaling fields. The patched spec is resolved and
validated as the Java resolver does. An equal record with no pending application
does not write or notify. PATCH preserves the registration incarnation; DELETE
followed by re-register creates a new generation, so old physical work cannot
debit the replacement's counters.

### Checks actually run (local, no VM)

- RED before implementation: `.local/m2-task4b-persistence-red.txt` records 10
  failing child-process persistence tests and the pre-existing PATCH review RED
  (all three PATCH cases returned 405). The generation regression already
  passed.
- `cargo test -p nanofaas-control-plane --lib --locked --offline`: **91 passed**
  (including the 24 catalog storage tests, the Codex coordinator reviews for
  task retention, fail-closed body admission, post-rename panic and shutdown
  ownership, the delete-retirement reviews and six new state
  transaction/fail-closed tests).
- New child-process tests: `catalog_restart` **10 passed** (register/restart/
  invoke, delete/restart absent, simultaneous distinct registrations, PATCH
  restart plus no-op byte equality, malformed/unknown/over-count/over-byte
  startup failure before listeners, unavailable managed record preservation and
  409 dispatch, real pre-rename permission failure, SIGKILL after acknowledgement,
  environment path mapping, volatile+explicit-path rejection).
- `catalog_generation` **1 passed** (delete during a held invocation, recreated
  generation isolation). Codex's `catalog_patch_review` **3 passed** (nulls,
  whole-block replacement, immutable/invalid rejection, capacity PATCH
  incarnation isolation).
- `cargo test --workspace --locked --offline`: **324 passed, 0 failed, 2 ignored**
  (the pre-existing CLI ignores).
- `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`:
  clean. `cargo fmt --all -- --check`: clean.
- `python3 -I scripts/check_contract_inventory.py --source
  /home/michele/projects/nanofaas`: **40 fixtures, 15 scenarios, 72 keys**.
- SDK hashes: **262 checked, 0 changed** against `.local/sdk-before.json`.
- `python3 -I scripts/check_catalog_process_local.py`: **PASS** for 16 concurrent
  registrations surviving abrupt restart, a no-op PATCH while storage is
  unavailable, failed-save isolation of disk/memory, deletion surviving restart,
  and the bounded unavailable reason preserving full recovery metadata.

The SIGKILL-after-acknowledgement test proves the acknowledged write reached the
filesystem; it is not a physical power-loss durability claim. The Task 4a
`strace` syscall evidence remains the storage-path proof; Task 4b did not rerun
it.

### Final independent acceptance

Codex reran the complete workspace (324 passed, two ordinary CLI ignores),
formatting, clippy, the real-process catalog probe, and composition with
build-metadata (four tests). Both normally ignored real CLI tests passed when
explicitly enabled. Real TLS verification and the unchanged Rust/Python SDK
probes passed; the Python probe includes callbacks, retry and keyed replay.
All 262 SDK file hashes remained unchanged; the contract manifest now freezes
134 Java sources, with the original 40 fixture expectations preserved.

Independent regressions first reproduced slow-body admission after an uncertain
commit, missed retry retirement after a cancelled DELETE caller, a blocking-task
panic after rename incorrectly classified as an uncommitted save, shutdown
abandoning an accepted save at the transport deadline, retries starting after an
uncertain DELETE, and an unbounded reported provider reason. All now pass.
The task-handle retention issue was found by source review and corrected before
its independent read-only measurement ran; it is not claimed as a runtime RED.

Final cleanup uses one coordinator constructor with mandatory invocation state.
The old process “dropped caller” check was removed: it half-closed the connection
and kept reading, so it did not prove cancellation before commit. Gated unit
regressions abort the caller while the blocking save is paused and check the
committed state and retry retirement before shutdown can mask missing cleanup.
Pause guards release their gates even if a test assertion fails. The independent
process probe verifies no-op PATCH with unavailable storage, which is stronger
than comparing identical serialized bytes.

### Remaining work and temporary incompatibilities

- Provider application/reconciliation for managed DEPLOYMENT records is M4; this
  build has no provider and no stub poller.
- The temporary LOCAL restore refusal was removed and independently verified in Task 5a; valid LOCAL records now serve identity invocations after restart.
- Replica routes, the asynchronous queue and CLI PATCH completion remain
  separate work; CLI update behavior is not emulated with delete/create.
- Broader `NANOFAAS_*`/Spring configuration compatibility is Task 5.
- No footprint or aggregate-memory claim is made for Task 4b. Complete M2
  acceptance still requires Task 5 and a new artifact measurement.
