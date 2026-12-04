# Incremental architecture assurance plan

Spec: ../specs/2026-12-04-architecture-assurance-design.md. User authorized
ordinary execution without another design approval. DeepSeek performs bounded
audit/implementation assignments; Codex owns decisions and independent checks.

- [x] Audit the defined slice, corroborate findings, separate blockers from debt.
- [x] Evaluate pinned tools on local Rust 1.100.1; record actual compatibility,
  cost and analysis scope. Select the minimum useful recurring checks.
- [x] Version component/dependency/state/extension contracts and scoped exceptions.
- [x] Add standalone reproducible dependency/source checks and deliberate positive,
  negative and analysis-gap fixtures. Exclude tools from the product graph.
- [x] Fix confirmed blockers with separate structural/behavior changes and checks.
- [x] Generate advisory complexity/coverage and bounded critical mutation evidence,
  clearly stating feature, macro and cfg(test) coverage and unexecuted scopes.
- [x] Provide local/CI commands and update AGENTS, assignment and acceptance rules.
- [x] Independently verify rules fail on violations, pass the allowed project and
  surface unsupported analysis; check SDKs and core dependency isolation.
- [x] Reassess D28 acceptance and resume the port under the updated process.

First controls accepted: [root review](../../reviews/2026-12-04-architecture-assurance-root-review.md). A1 is closed and private D26/D28 bootstrap accepted: [root review](../../reviews/2026-12-04-bootstrap-single-snapshot-root-review.md). Source-refresh preparation has resumed under the new acceptance process.
