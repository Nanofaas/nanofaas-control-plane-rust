# Removal-pending registry foundation — root acceptance

Accepted as the bounded state/error-mapping foundation after independent review
and frozen-source verification. This does not accept D23 end to end or enable a
public Kubernetes provider.

## State and boundaries

RegisteredFunction owns the existing recovery entry and one Unavailable enum.
Application-unavailable preserves its prior behavior; RemovalPending retains a
bounded resource summary. There is no second map, catalog format, task owner or
new dependency. The API maps the dedicated outcome to 409
FUNCTION_REMOVAL_PENDING using the Java message/list shape.

The name remains reserved; ordinary removal, update and dispatch lookup refuse
it, and list/get keep it hidden (GET404 in this foundation). Tests exercise the
real router's invoke/enqueue and mutation mapping using a synthetic marker.
DEPLOYMENT registration is still refused by the existing capability gate.

Marking the record does NOT retire existing physical capacity, pool leases or
retry work: those belong to the subsequent owned lifecycle transaction. The
current tests start with a restored unavailable record that has no capacity.
Thus this acceptance is not evidence that a running deployment is safely torn
down. Retry DELETE and full restart reconciliation remain open.

Diagnostics retain at most 64 strings using the existing 512-Unicode-scalar
bound and blank fallback. Java counts UTF-16 units; this diagnostic-bound detail
is explicitly not exact Java text parity. Full recovery identifiers are retained
unchanged. Marker accounting may exceed a configured registry cap to preserve
recovery; replacement does not accumulate bytes. Existing application-marker
accounting is unchanged, verified at the prior exact328-byte boundary and327
rejection. Counts are policy accounting, not an allocator/RSS measurement.

The creation method/constants remain cfg(test) until the real transaction uses
them. A single variant has a narrow non-test expect(dead_code), with removal
condition documented in code. Remove it when lifecycle integration creates the
state. No blanket lint suppression was introduced.

## Verification

Root's final run on the frozen source: **1131 passed, zero failed, one ignored**
across60 test summaries. Formatting and all-target no-default Clippy with
-D warnings passed. Architecture checks passed14 normal/build dependency
profiles (110 packages each, no forbidden packages) and15 intentional checker
fixtures. Source analysis reports4349 unknown references, explicitly unverified;
this is not whole-program, macro or test-support architecture proof. SDK hash
comparison checked262 files, none changed/missing. All seven agent-delivery
hashes matched; the five current implementation/test hashes also remained
unchanged across root's final run.

Independent root regressions verify real Catalog.save/load byte preservation,
full oversized recovery identifiers, volatile marker behavior, repeated bounded
Unicode diagnostic replacement, unknown-name no-op and exact existing budget
admission. Agent tests add router mappings, unavailable/missing controls and
budget pressure. All application tests run locally; no cluster/VM claim.

A true pre-implementation behavioral RED was not captured. Root inspected the
agent's later negative-control output: misclassifying removal as application
pending makes the registration regression fail with the wrong Pending variant;
restoring behavior passes. Initial missing-import/type errors are not RED
behavior evidence. This verifies that one test catches that classification bug,
not a claim of test-first development or mutation coverage of every branch.

Reproduce with normal installed Cargo:

- `cargo test -p nanofaas-control-plane --locked --offline --no-default-features`
- `cargo fmt --all -- --check`
- `cargo clippy -p nanofaas-control-plane --locked --offline --no-default-features --all-targets -- -D warnings`
- `sh scripts/check_architecture.sh target/removal-pending-architecture`

Disposable root artifacts: target/architecture-evaluation/removal-pending-frozen
(core.log, clippy.log, architecture reports and source-before.sha256). SDK hash
comparison is a supplemental workspace check, not a standalone CI command.

## Frozen hashes

- `crates/control-plane/src/registry.rs`: `bf10db36820868c93add5e31e5c69b420bf64b7c0b309b15e24e3024218bef71`
- `crates/control-plane/src/api.rs`: `c1d5bb2505e2bcda8878381a26e60b997ac54dff3427430011e67a5ef92d8d5a`
- `crates/control-plane/src/state.rs`: `5be45fa0f2d76d58e8fb8d8253901522b93f78d6218581dd6a1a96f1ab1f9c74`
- `crates/control-plane/src/lib.rs`: `fa2160124e4280e6a94ba8eebfd14fc88aa920f476a4d248c310c458867e4d10`
- `crates/control-plane/tests/support/removal_pending_root.rs`: `bd8ef0485ce71b67317472ad329253c3f706985d8a6312c4e28bda8419e5539e`
- `crates/control-plane/tests/catalog_restart.rs`: `959b924519434198367f36d8536d60206a53f9f10d8685242b57f21c74a35514`
- `docs/reviews/2026-12-04-managed-mutation-ordering-deepseek.md`: `4afd8eacdbc4d0b5f7be0fccfb1bcede4fb450a0b6078dbc059407923f6402ec`
