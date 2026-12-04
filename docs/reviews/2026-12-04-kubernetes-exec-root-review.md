# Private exec executor — root acceptance

Status: Task 1 accepted independently. Bootstrap/shared-client integration and
the public provider remain pending. D29/D30/D31 are implemented in this private
executor; they are not yet claims about the public deployment path.

## Accepted behavior and architecture

One concrete async executor returns Unchanged, Token or Certificate. It executes
literal argv, discards stderr, preserves JSON/YAML and observed scalar coercions,
accepts valid nonzero output, distinguishes empty token from absent token and
keeps Java token/certificate precedence. Missing/nonexecutable commands and
invalid/no-op output preserve fallback through Unchanged. Exact apiVersion
comparison retains absent versus empty. Expiration is ignored.

Root rejected guessed kube API fields, accidental expiry validation, an empty
apiVersion normalization, insufficient diagnostic tests and a child guard that
took its child before await. The final guard retains ownership across wait/read.
Only cancellation/error transfers the killed child to one async cleanup task;
normal execution stays inline. No credential buffer enters cleanup. The captured
runtime handle supports scheduling without requiring an entered runtime at Drop;
runtime survival is still required for reaping. Descendants are not covered.
This is the bounded A8 exception justified by the reproduced Tokio orphan race,
not an added process-supervision framework.

Java accepts trailing text after a complete JSON credential. An existing
serde_json stream of IgnoredAny finds the prefix without building a Value tree;
the existing serde-saphyr DTO parser then preserves observed scalar coercions.
No custom scanner, coercion framework, trait, shared state or extra lock.

Bootstrap still owns source/path selection and the shared client owns active
credentials/generation/publication. This increment does not touch those owners.
The module is cfg(test)-only. The lockfile adds one direct edge to already-resolved
serde-saphyr 2.2.0; Tokio process is a dev feature. No new resolved package or
normal dependency is introduced. Test fixture length is not runtime complexity.

## Independent checks on frozen source

Root ran:

```sh
cargo test -p nanofaas-control-plane --locked --offline --no-default-features
cargo fmt --all -- --check
cargo clippy -p nanofaas-control-plane --locked --offline --no-default-features --all-targets -- -D warnings
sh scripts/check_architecture.sh target/architecture-evaluation/exec-root-final/architecture
```

- Full core: **1,111 passed, zero failed, one ignored**, across 60 summaries.
  Includes 24 focused executor tests. HTTP/TLS fixtures ran locally on loopback.
- Frozen executor cancellation: eight independent process runs passed. Earlier
  native failures, zombie inspection, upstream evidence and isolated controls
  are versioned in tools/kubernetes-exec-process-probe.
- fmt and all-target core Clippy passed.
- Architecture: 14 legal feature profiles passed normal+build dependency rules
  (110 packages each, no forbidden Kubernetes dependency); 15 rule/violation
  fixtures passed. Source extraction has **4,244 unknown references**, explicitly
  unverified. Test-support paths and macro bodies are not whole-program proofs.
- Source/manifests/lock hashes matched before/after checks. SDK verification:
  262 files checked, zero changed or missing.

Local logs: target/architecture-evaluation/exec-root-final. These are execution
artifacts, not prerequisites for the canonical commands above.

Frozen module SHA-256:
`423ff42831c4f2127032df1d1193200558f874fbe9f95135a0c790111447e86e`.
Support tests:
`0b3d14a51aed516ad2f05e31f4456b87dcbee63a89f91aa6c3eeed0dfbee9f7e`.

Root inspected actual negative-control output: taking the child before await
failed reaping; removing JSON-prefix handling failed the trailing-text test.
Diagnostic tests capture valid/nonzero/malformed/certificate paths and require
a deliberate synthetic leak to be observable. These controls demonstrate useful
failure detection; they are not a claim that every test was developed red-first
or that the whole component has undergone mutation testing.

## Limits and next step

Trusted local command stdout remains unbounded, matching the chosen scope; no
new output cap or exec timeout is invented. Linux direct-child lifecycle and
the versioned parser cases are tested, not Windows or all Jackson/YAML inputs.
The absolute candidate for an empty parent PATH entry is an executor invariant,
not a demonstrated Java equivalence. No final edge footprint or full provider
claim is made. Next: Task 2 source integration, retaining native TLS transport
and one refresh publication owner, followed by OIDC/D32 and public lifecycle.
