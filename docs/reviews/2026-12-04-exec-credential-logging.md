# D29 — exclude exec credentials from diagnostics

Decision: correct the demonstrated Java defect under the user's standing
authorization to report Java bugs and implement corrected Rust behavior. No new
compatibility approval is needed. Java issue:
[NanoFaaS #303](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/303).

Original Fabric8 8.0.0 KubeConfigUtils logs merged exec stdout/stderr at WARN
when the process exits nonzero, before parsing that output. A synthetic command
emitting valid ExecCredential JSON with a token and exiting 7 produces a
credential-bearing warning during initial config loading and again during
explicit-file refresh. The valid token is still accepted.

Root reproduced this twice, then added the official SLF4J Simple 2.0.20 binding
to the hash-pinned standalone oracle. The versioned runner passes five selection
observations and asserts exactly two token-bearing warnings. The logging binding
is test-only and does not replace the original authentication implementation.
See tools/java-oracles/k8s-exec-refresh for commands, provenance and limitations.
No real credentials, cluster, VM or Java source edit was involved.

Rust's future exec implementation must exclude raw stdout/stderr and unredacted
credential objects from logs and error formatting. Report exit status/category
where useful. Preserve valid-output acceptance independently of this logging
correction; do not silently make every nonzero exit fatal. Add a captured-log
negative assertion using a unique synthetic token before accepting exec support.

Status: defect reproduced and issue opened; corrected exec support is still
pending. The current private Rust source facade explicitly rejects exec and does
not execute or log command output. That is not claimed as completion of D29 or
of plugin compatibility. This requirement gates the next exec increment.
