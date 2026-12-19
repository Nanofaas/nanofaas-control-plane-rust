# Exec outcome oracle: independent review and D30/D31

Root independently replayed all 17 observations in
`tools/java-oracles/k8s-exec-outcomes`: exit 0, canonical output matched,
17 hash-pinned JARs, zero original application sources. Driver SHA-256:
`274817fc16ed5393f650d4f7d8b9d7e1ef067ba78fef1cb3b92114f9ca1e7998`;
results: `a01b9ef1da640217cef6b32373a7b42567f185b2994dc5e58904ca0441352b50`.
The runner is independent of `.local`; README contains replay instructions.

## Correct demonstrated defects

- D30: pass exec arguments literally, without an implicit shell. Original Java
  expands `$(printf synthetic-expanded)` before the intended command sees it.
  [Issue #304](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/304).
- D31: parse credential stdout only; discard diagnostic stderr. Original Java
  merges streams and ignores a valid credential when stderr precedes stdout.
  [Issue #305](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/305).
- D29 also covers parser exception snippets: the expanded oracle detects four
  additional credential-bearing lines from the merged-output parsing failure,
  in addition to two nonzero-exit warnings. Never format parser errors containing
  credential input. [Issue #303](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/303).

These corrections use the user's standing authorization for demonstrated bugs.
The Kubernetes [ExecConfig contract](https://kubernetes.io/docs/reference/config-api/kubeconfig.v1/)
defines command arguments and structured credential output on stdout; the
[authentication documentation](https://kubernetes.io/docs/reference/access-authn-authz/authentication/#input-and-output-formats)
also specifies stdout. The oracle README records Java observations, not the
desired corrected behavior. No Rust exec implementation is accepted yet.

## Preserve other observed behavior

Accept JSON and YAML, valid output even on nonzero exit, and token precedence
over certificate output. Ignore expiry as Java does. Distinguish an empty token
from an absent token. Malformed/unmatched/missing output and missing or
nonexecutable commands preserve the existing fallback. Resolve bare commands
against the parent PATH before applying child environment overrides; this is
not classified as a bug. Bootstrap already owns relative command rebasing.

The process feasibility probe in `tools/kubernetes-exec-process-probe` proves
async runtime progress, separate streams, and direct-child cancellation/reaping
on this Linux host. Enabling Tokio process adds zero resolved packages here.
It does not prove descendant cleanup or Windows behavior. No new output limit
or timeout policy is introduced by this evidence.

Scope: these are original Config parsing/refresh observations, not NanoFaaS
HTTP, TLS, provider integration, or whole-architecture acceptance. Certificate
strings are synthetic and do not prove a usable identity. Integration tests
must cover real local mTLS, generation publication, cancellation and precedence.
