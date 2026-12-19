# D28 — Explicit Kubernetes CA validation and trust policy

Status: approved by the user on 2026-12-04: explicit bundle only, reject invalid
bundles. Implementation still requires independent acceptance.
Java invalid-bundle defect: [issue #302](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/302).

The independent Java [probe](../../tools/java-oracles/k8s-ca-trust/README.md)
passed five observations on 2026-12-04, using the original factory and pinned
Fabric8 8.0.0 dependencies. Java adds an explicit valid CA to the JDK default
roots. An empty, arbitrary-text or invalid-DER PEM file is silently ignored:
client construction succeeds with the default roots. An existing trust manager
retains its snapshot after the file changes. No HTTP or cluster was used.

Native kube Config.root_cert instead supplies the entire trusted root set.
Without an explicit bundle it uses platform verification. Its kubeconfig
loader can return an empty root vector for a non-PEM file; that is not sufficient
startup validation. PEM decoding alone also does not validate X.509 DER.

## Proposed choice

Use the native explicit-bundle policy: when a CA is supplied, trust only the
certificates in that bundle and reject empty or malformed bundles before
requests. Apply the same rule to service-account CA, kubeconfig CA paths and
inline CA data. With no supplied CA, keep the platform defaults. Keep the trust
snapshot fixed for the client lifetime, as in Java. SDKs remain unchanged.

This changes valid configurations too: a server signed by a public CA absent
from an explicit private bundle would be accepted by Java but rejected by Rust.
The configuration must include every required root. It avoids a second trust
policy layered over the native client, but compatibility is a user decision.

An alternative is retaining Java's addition of system roots while correcting
only invalid-bundle handling. This is feasible using the already locked native
certificate loader; it requires explicit merging, platform-error handling and
tests. It is not dismissed as impossible or an unacceptable footprint cost.

## Acceptance required after decision

The current private loader is a draft and is not accepted. Verify both CA
sources and inline data with valid, empty, non-PEM, invalid DER and mixed valid/
invalid bundles; reject invalid input even for an HTTP endpoint. Check actual
local TLS trust and snapshot behavior. Run independent core, lint, dependency
and SDK checks. Do not equate the agent's passing tests with policy acceptance.
