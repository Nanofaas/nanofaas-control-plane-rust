# D26 — Selected kubeconfig context validation

Status: approved by the user on 2026-12-04. Bootstrap implementation and independent acceptance remain open.

## Evidence

[Reproducible comparison](../../tools/java-oracles/k8s-kubeconfig-selection/README.md):
11 original Java factory cases and 6 native Rust parser/merge cases, all local.
Java results SHA-256:
`c6d6f5c89b843af57406f0e2ac3d918fe280df2ad9b4521a8329b5a19121bbaf`.

A nonempty valid kubeconfig without current-context produces a Java client with
no selected context, namespace or credentials. With two files, the first
selecting an absent context and the second selecting a valid one, Java uses
the second. The native Rust parser instead rejects both configurations with
`CurrentContextNotSet` / `LoadContext`. Valid contexts and ordinary first-file
precedence match. This is a compatibility difference, not a Java bug claim;
Java also supports configuration overrides outside this fixture.

## Approved decision

Use native Rust validation: fail explicitly when a selected nonempty kubeconfig
has no current context or selects a nonexistent context. Do not silently use
another context or service-account credentials after this validation failure.
Missing/empty/non-file kubeconfig paths retain the separately evidenced
service-account fallback. Malformed YAML still fails. An invalid refresh must
not publish a replacement client or change its endpoint; existing authorized
requests and generation ownership remain governed by the client policy.

This avoids a custom context-selection algorithm and makes configuration errors
visible. It changes behavior for the two invalid-context cases above. SDKs,
valid-context configurations and the optional nature of Kubernetes are unchanged.

## Limits and next verification

Evidence covers configuration construction, not HTTP, TLS or a cluster. The
Java fixture pins a master URL to isolate selection. Native evidence tests merge
and validation, not the eventual bootstrap adapter. Bootstrap must separately
test path filtering, fallback, namespace/endpoint precedence and refresh. No
new dependency, release size or memory claim follows from these probes.
