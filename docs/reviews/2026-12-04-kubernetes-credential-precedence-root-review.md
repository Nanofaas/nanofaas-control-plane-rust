# Credential precedence — independent Java replay

2026-12-04. This accepts the five-case investigation, not a Rust refresh
implementation or a public Kubernetes feature.

Codex reviewed the synthetic driver, original-factory provenance, pinned 19
JAR hashes and replay runner. The runner compiles the original factory from
Java baseline 8a681ff4 into a fresh output directory. It removes Kubernetes,
Java-option and proxy environment overrides for both compilation and execution;
the probe disables service-account discovery. No Java/SDK source is edited.

Independent local replay used the documented command in
[the oracle](../../tools/java-oracles/k8s-credential-precedence/README.md), with
JAVA_TOOL_OPTIONS=-Dkubernetes.auth.token=synthetic-unwanted and
HTTP_PROXY=http://127.0.0.1:9 deliberately supplied. Exit status 0; all five
observations matched byte-for-byte after canonicalization. Results SHA-256:
`04eb9298253e16b4f90e343316a48f1acc8025d97d3c09e8d3faaa07c3965848`.

The observations establish inline token over auth-provider, exec replacing
inline token in the synthetic case, Basic over auth-provider, and ignored
kubeconfig tokenFile. Root rejected DeepSeek's initial proposal because it used
different precedence. Native kube auth configuration is not by itself evidence
of Java-compatible wire behavior.

Scope is five initial HTTP requests through the original NanoFaaS factory and
Fabric8 8.0.0, with local loopback and synthetic credentials/exec output only.
This does not establish 401/proactive refresh, real provider plugins, full
property/environment precedence, TLS, or cluster integration. Existing refresh
oracles remain separate evidence. No permanent scope exclusion is approved.

Next: credential-only extraction using the existing single-snapshot merge and
context selection, then independent review before integration with the existing
client generation/refresh owner. No second parser, transport owner or credential
state authority is justified by this investigation.
