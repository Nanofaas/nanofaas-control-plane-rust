# Bootstrap single-snapshot blocker

Authorization: existing port scope + architecture review request. A1 gates source
refresh/public bootstrap; no new public feature or SDK change. Keep D28 trust
policy and D26 context semantics. No user decision needed for preventing panic on
malformed concurrently replaced source bytes.

Owner: DeepSeek implementation, Codex independent acceptance. Do not start until
the source-checker assignment is frozen. Only bootstrap and its support tests.

1. Replace the check/read-again path with one owned byte snapshot. Decode UTF-8
   (including BOM) and UTF-16 BOM safely; reject odd length and invalid code units
   as path-bearing errors. Reuse native `Kubeconfig::from_yaml`, not a new YAML
   parser, temp credential files, a new dependency or catch_unwind.
2. Preserve native relative-path rebasing for CA, client certificate/key,
   token-file and exec commands containing a path separator. Preserve bare exec
   command lookup, absolute paths and multi-document first-wins merging.
3. Keep source selection (missing/nonregular/unreadable/byte-empty skips), strict
   selected-source errors, contexts and strict D28 CA handling unchanged. CA
   loading/conversion must not change effective static trust; record any remaining
   separate CA file reads rather than claiming atomic multi-file snapshots.
4. Add deterministic tests for parsing an already captured snapshot after path
   removal/replacement, odd UTF-16, valid UTF encodings, relative/absolute paths
   and multi-document precedence. Avoid flaky concurrent writer loops as proof.
5. Run focused bootstrap and Kubernetes tests, fmt/clippy and architecture rules.
   Report state ownership, new complexity, new dependencies (expected none),
   actual test scope, and remaining limitations. Freeze for independent review.

Completed and independently accepted: [root review](../../reviews/2026-12-04-bootstrap-single-snapshot-root-review.md). Eight new tests; 1,039 total passed, one ignored. No public provider enablement.
