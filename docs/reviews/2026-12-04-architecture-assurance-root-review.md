# Architecture supervision — independent acceptance of first controls

2026-12-04. Codex accepts the bounded review, contract and version-1 architecture
controls. This does not accept public Kubernetes integration or the whole port.
A1 (single-snapshot bootstrap) still blocks credential refresh/public bootstrap;
its separate implementation plan is already assigned to DeepSeek at xhigh.

## Review decisions

DeepSeek inspected lifecycle/admission/transport and private Kubernetes paths.
Root checked findings against code rather than accepting the report verbatim:

- Confirmed the bootstrap read/check/reopen race as a blocker.
- Confirmed the two capacity dependency cycles as bounded structural debt.
- Rejected shortening the provider settings lock: it serializes setting updates
  with observer publication and prevents stale values overwriting newer ones.
- Rejected generic post-commit catch_unwind without a demonstrated failure path;
  capacity listener callbacks already contain panics.
- Separated missing future provider/auth integration from architecture defects.
- Classified large admission/completion functions as review candidates with real
  ordering/ownership constraints, not mandatory splits based on a metric.

The contract documents responsibilities, permitted directions, state authorities,
publication/Drop invariants and extension criteria. New traits/crates/state copies
require a concrete need. SDKs and behavior compatibility remain existing gates.

## Independently executed evidence

- `sh scripts/check_architecture.sh target/architecture-evaluation/gate-final`
  passed with the pinned toolchain on PATH. It needs no `.local` file.
- Cargo fixtures: six real temporary Cargo resolutions (allowed, normal,
  renamed, build, dev-only, transitive) plus three declaration-policy violations;
  all expected outcomes. Fourteen legal feature profiles passed normal+build
  core isolation. Dev Kubernetes dependencies are intentionally not forbidden.
- Source checker: 14 fixture tests passed. Real repository: 37 runtime source
  files, 7 Kubernetes, 1 catalog and 1 transport selector; no rule violations or
  fatal diagnostics. All 3,954 non-fatal unknown references remain explicitly
  unverified. These are source-reference rules, not type/call-graph completeness.
- Additional CLI check on disposable copies: allowed fixture exits 0;
  missing-module and alias-import violations exit 1 with matching diagnostics.
- Root requested and verified fixes for empty rule selection, silent nested-file
  relocation, selector/documentation mismatch and unnecessary dual CLI rendering.
- Tool fmt and all-target Clippy with `-D warnings` passed. `git diff --check`
  passed. SDK hash comparison: 262 checked, zero changed/missing.
- Optional semantic fixture runner passed: macro/build edges in core, plus
  feature/test edges with all features and cfg(test). Syntax metric runner's
  valid/invalid fixtures and actual-source scan passed; baseline is advisory.
- Coverage and mutation probes, costs and exact limitations are in the
  [tool evaluation](../architecture/tool-evaluation.md) and dated JSON baseline.
  The initial zero-test mutation result was discarded. Corrected 24-test subset
  reports 2 caught, 2 timeouts, 1 survivor; the survivor is caught by an existing
  lifecycle test when selected. The clean-snapshot runner reproduced the subset
  result; the focused lifecycle runner checks actual shard selection.

## Adopted minimum and limitations

Blocking: declared workspace direction, reviewed feature inventory, core resolved
Kubernetes exclusion, and the four precise source-boundary rules. Rules have
intentional violation fixtures and fail on extraction/selection errors.

Optional: semantic graph exploration, dependency inventory, syntax complexity,
compiled coverage and bounded mutations. Their cost does not enter the runtime
binary, and none adds a product dependency. No arbitrary score threshold.

All cfg branches are combined in source checks; macro bodies/build-generated
code require separate analysis/review. Only the current host dependency graph
was resolved. Manual ownership/locks/lifecycle review remains mandatory. Existing
cycles are named debt, not a global acyclicity claim. No remote application-test
workflow, VM, deployment or SDK change was introduced.

Follow-up: [source-rule v2](2026-12-04-architecture-reexport-guard.md) closes a demonstrated provider re-export bypass; the suite now has 15 source-fixture tests. The original v1 evidence above remains a dated record, not a claim that the bypass was detected then.

A1 subsequently closed and private bootstrap accepted: [independent review](2026-12-04-bootstrap-single-snapshot-root-review.md). Credential source-refresh preparation has resumed under the new contract.

Final offline entry-point replay also passed after exporting CARGO_NET_OFFLINE
for archunit's nested metadata process: fourteen legal dependency profiles,
fifteen source fixture tests, no source-rule violations. The post-A1 source
scan reports 3,969 non-fatal unknown references; these remain unverified, not
resolved merely because the command passes. SDK hash comparison again checked
262 files with zero changed/missing. The export and reproduction command are
versioned, with no machine-specific path.
