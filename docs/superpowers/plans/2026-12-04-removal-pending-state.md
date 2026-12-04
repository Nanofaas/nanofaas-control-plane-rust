# Removal-pending state implementation plan

**Goal:** Give the existing registry a concrete removal-pending outcome and map
it to D23's HTTP 409, as the first bounded public-provider integration increment.
**Architecture:** RegisteredFunction retains the sole recovery record and
unavailability owner. Extend that representation; do not add a parallel map,
provider trait, task, crate or persistence format. API formatting consumes the
registry outcome. Provider I/O and transaction ordering remain a later slice.
**Tech stack:** Existing Rust enums, registry and Axum test facilities only.
**Spec:** ../../reviews/2026-12-03-kubernetes-partial-deprovision.md,
../../reviews/2026-12-04-public-provider-integration-map.md and
../../architecture/README.md. D23 is already approved by the user.

Status: accepted as a private state/mapping foundation; evidence in
../../reviews/2026-12-04-removal-pending-root-review.md. Test-first sequencing
was not achieved; the later behavioral negative control and limits are recorded.

## Design decision and scope

Prefer a concrete distinction between application-unavailable and
removal-pending in the existing unavailability representation. Preserve the
managed-recovery deletion guard and existing application-pending messages.
A separate application-state map would duplicate names and lifecycle ownership;
string-prefix recognition would make error routing fragile. Neither is needed.

A removal-pending record reserves its name, remains in catalog_entries, is not
listed as available and cannot dispatch or PATCH. Ordinary registry removal
must not discard it: only the later owned cleanup transaction can authorize
forgetting resources after successful deprovision. Keep that transaction out
of this slice rather than implementing a pretend successful DELETE.

The marker is volatile: saving existing recovery data must not add schema
fields. Restore retains the managed record as application-unavailable until
provider reconciliation. Do not promise that restart remembers removal intent.

Bound retained diagnostic resource names to at most 64 entries and reuse the
existing bounded_reason policy for each entry (blank fallback and 512 Unicode
scalar values). Record that Java uses UTF-16 length for this diagnostic bound;
do not expand this task into a new text-compatibility subsystem.
Do not truncate the durable recovery identifiers. Match the removal error
message from FunctionRemovalPendingException, using Java-style list formatting
rather than Rust Debug's quoted string list. API body remains error/message;
GlobalExceptionHandler does not expose a separate remainingResources field.

## Task 1 — registry outcome and HTTP mapping

Files: crates/control-plane/src/registry.rs, src/api.rs and narrowly required
call sites/tests under crates/control-plane. Use existing test modules or one
focused support file. Do not expose a public state-injection API for tests.

- [x] Add failing behavior tests using a synthetic managed recovery record:
  pending removal reserves the name, refuses update/dispatch, stays absent from
  available list, retains complete catalog data and cannot be forgotten by
  ordinary removal. Distinguish application-pending and missing controls.
- [x] Verify the later classification negative control and record the deviation:
  pre-implementation behavioral RED was not captured; compile errors do not
  count. Root review documents the observed failure and restored pass.
- [x] Implement the minimal concrete state/outcomes in the existing record.
  Preserve core EXTERNAL/LOCAL semantics, generation identity and retained-byte
  accounting. Name diagnostic bounds and account for retained marker memory
  consistently with the existing registry policy.
- [x] Map removal-pending mutation and invocation outcomes to status409 and
  FUNCTION_REMOVAL_PENDING with the exact message shape. Test both invocation
  lookup branches, and preserve application-pending409 and missing404 controls.
- [x] Test bounding, Unicode boundaries, unchanged recovery identifiers and
  save/reload behavior. No synthetic assertion that a public provider exists.
- [x] Run focused tests, no-default core suite, fmt, Clippy and architecture
  checks. Root independently reviews; freeze source and report exact scope.

## Acceptance limits and next slice

This accepts a state representation and response mapping, not D23 end to end.
No production provider yet drives the marker. In particular public registration
still encounters the current DEPLOYMENT capability gate; do not claim that
pending registration through the real provider path is covered here.

Next: owned managed transaction applies the marker, retires generation/pool/
retry work, retries all removals, retains recovery after failures and performs
restart reconciliation. DeepSeek's ordering analysis informs that next plan.
No OIDC work, SDK changes, new normal dependencies, VM or remote execution test.

Verification commands (normal installed toolchain):
`cargo test -p nanofaas-control-plane --locked --offline --no-default-features`,
`cargo fmt --all -- --check`,
`cargo clippy -p nanofaas-control-plane --locked --offline --no-default-features --all-targets -- -D warnings`,
`sh scripts/check_architecture.sh target/removal-pending-architecture`.
