# M3-1 scheduling index progress

Date: 2026-12-02. Status: **test-only index foundation accepted after independent Codex review**.
This is not M3 completion, not a delivered queue module, and not production binary content.
M2 remains open. Codex reviewed the implementation and ran independent verification.

## Authorized files

- `crates/control-plane/src/scheduler.rs` — private module, compiled only under `#[cfg(test)]`.
- `crates/control-plane/src/lib.rs` — `#[cfg(test)] mod scheduler;` plus the `#[path]` test
  module declaration.
- `crates/control-plane/tests/support/scheduler_index_policy.rs` — trace/conformance tests.
- M3 design/plan/source-inventory docs and this progress doc.

No `Cargo.toml`, `build.rs`, `IMPLEMENTED_MODULES`, public API, production module, manifest,
SDK or Java file was changed. The `async-queue`/`sync-queue` features remain absent; this is
foundation evidence only.

## Implemented contracts

- `FunctionGeneration { function: String, id: u64 }`, defined once for later reuse by the
  capacity task; positive id and Java-blank function validation.
- `TicketId { execution_id: String, attempt: i32 }` with Java `String.isBlank` semantics
  (`Character.isWhitespace`, not Rust `trim`) and positive-attempt validation.
- `SchedulingTicket` with non-negative sequence, `enqueued_at`, non-null `not_before` and
  optional `queue_deadline`.
- `SchedulingIndex`: `add` refuses duplicate ids before mutation; `remove` is idempotent;
  `select` is a pure `&self` scan; `defer` and `advance_scan_window` are no-ops; `size`;
  `clear` resets identity/turn bookkeeping.
- `PerFunctionIndex`: groups by function **NAME**, per-name FIFO, active order, turn cursor,
  batch 2, any successful remove counts a turn (including middle removal), documented
  cross-function out-of-band perturbation, blocked name skipped without removal, future head
  blocks later ready work in the same name at index level.
- `SharedQueueIndex`: groups by **GENERATION**, per-generation FIFO, one head per generation
  in a `BTreeSet` ordered by `(sequence, Java UTF-16 executionId, attempt)`, oldest runnable
  head selection, blocked head bypassed without mutation, future head blocks later ready work
  in the same generation, old-generation future does not block a new generation, runnable
  predicate once per generation per scan.
- Queue deadline is deliberately not consulted by the index: an expired ticket remains
  selectable; expiry belongs to the engine.

## Evidence

RED evidence: `.local/m3-index-red.log` (implementer summary), independently checked
against actual Cargo tool output preserved in `.local/m3-index-red-raw.txt`: first missing
module, then a compiling stub with 2 passing constructor tests and 15 behavior failures.

Commands run from `/home/michele/projects/nanofaas-rust` (toolchain environment already
provided):

```
cargo test -p nanofaas-control-plane --lib --locked --offline scheduler
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline -- -D warnings
cargo fmt --all -- --check
```

Implementer results: **19 passed, 0 failed**; clippy exit 0; fmt exit 0.

Codex removed an unnecessary deep ticket clone on insertion in each index, reviewed the
26-row Rust replay against both actual Java generators, and independently ran:

```
cargo test -p nanofaas-control-plane --lib --locked --offline
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline -- -D warnings
cargo fmt --all -- --check
python3 -I scripts/check_contract_inventory.py --source ../nanofaas
```

All commands exited 0: **191 library tests passed**, none failed or ignored. Contract
inventory verified 40 cases, 15 M2 scenarios and the original 72 configuration keys;
the new queue properties are future integration work, not silently added to that inventory.
All 262 SDK file hashes remained unchanged. The 150 new source-inventory hashes were
independently checked against the pinned Java commit. The README reproduction command
recompiled the real Java indexes and matched all 26 rows byte for byte.

Local logs: `.local/m3-index-root-{lib,clippy,inventory}.txt`. No independent duplicate
Rust test module was added: the implementer incorporated the root's additional Java
corpus, and Codex inspected and reran those tests.

Oracle comparison is programmatic, not hand-copied:

- `oracle_matches_all_18_java_cases` reads
  `tools/java-oracles/scheduling-index-results.tsv` and compares all 18 rows.
- `review_oracle_matches_all_8_java_cases` reads
  `tools/java-oracles/scheduling-index-review-results.tsv` and compares all 8 rows:
  UTF-16 tie (per-function active order vs shared head order), attempt tie, queue-deadline
  ownership, future-head predicate skipping.

Additional source-conformance tests cover Java `isBlank` (including NBSP/figure-space/
narrow-NBSP accepted and U+0085 accepted), generation/attempt/sequence validation, duplicate
atomicity, idempotent absent removal, pure selection, defer/advance no-ops, clear reset and
reuse, per-function middle-removal turn, cross-function turn perturbation, shared middle
removal leaving the head, same-name generations, blocked/unblocked selection, per-generation
predicate-once, deep >64 blocked heads, empty scans not reordering, and UTF-16 comparison.

Artifact hashes for the new code/test files:

- `crates/control-plane/src/scheduler.rs`:
  `a1cef8dbadbbad7f8a5ffbe4bbcce9d07586409f256f21f6332aa0ef375a8b51`
- `crates/control-plane/tests/support/scheduler_index_policy.rs`:
  `43b7e01d74167c99ee544c849109a051653ad08dcb780ec3ffbc41ff460c56a4`

Oracle provenance (root-executed, preserved unchanged):

- primary output SHA-256:
  `53220edf9255954b2fbe3378e8deda6111644c93f79f6c5d55035bd1992c8698`
- review output SHA-256:
  `b16c526cedbddd730bfe31c12ed27724efdc413cb195e956e6839229fa7a8122`
- pinned Java baseline: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`
- JDK: Temurin 25.0.5.1+2

The oracles are index-only, not engine or HTTP proof.

## Limits and non-claims

- No scheduler engine, pending store, capacity/generation authority, queue ownership, HTTP
  route, configuration recognition, OpenAPI composition, metrics, manifest entry or Cargo
  feature was implemented.
- No full workspace, SDK or TLS run was performed for this isolated test-only foundation.
- No M3 or module completion claim; no M2 closure claim; no footprint or aggregate-heap
  claim.
- The root review oracle files were used and preserved; no Java/SDK edit.

## Remaining questions

1. Function-default validation remains an open M2 user question; do not implement the four
   `nanofaas.defaults.*` keys.
2. `max-input-references` failure mapping at queued admission/retry preparation remains a
   Task 3 source/oracle investigation, not an index blocker.
3. The capacity locking design must be reviewed before Task 1: an `RwLock` snapshot read is
   not lock-free; prove lock ordering and no lock held across an `await`.
