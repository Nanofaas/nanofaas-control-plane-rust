# Kubernetes builders: original Java oracle reviewed

Accepted as reference evidence only, 2026-12-03. The Rust Kubernetes provider
remains unimplemented. Java reference: `8a681ff4a83badd28f8350f68f227737e8cb5ce8`;
previous core oracle baselines remain unchanged.

DeepSeek, through Claude Code with explicit `xhigh`, prepared 57 original
builder observations. Root review found that JSON canonicalization sorted
input environment keys while output arrays retained insertion order: the
fixture lost information needed to reconstruct its own input. DeepSeek fixed
this by recording ordered entries for every model input, including before/after
cases, and added two original mapper binding observations. CPU values already
used exact decimal strings; no float conversion correction was necessary.

The corrected 59-row fixture preserves environment order and raw binding JSON.
Both binding observations produce `java.util.LinkedHashMap` and preserve the
supplied order through the builder. This establishes behavior for Fabric8's
mapper, not the Spring HTTP stack. Property compact-constructor normalization
and raw invalid cases remain explicitly scoped observations.

Root independently extracted and compiled the 15 unchanged source classes,
using 13 hashed binary JARs and no stand-ins. Candidate and published-runner
replays both exited 0 with byte-identical results: 59 rows, SHA-256
`40825fb051fe7ffcb9f598c38ea0d3c55dada410285bb6d6fe9fd497fd287e19`.
The two reported `ArithmeticException` rows are intended original Java results
for CPU values requiring fractional millicores, not harness failures.

[Driver, fixture, provenance and replay instructions](../../tools/java-oracles/k8s-resource-builders/README.md).
The classpath follows BOM versions, without claiming full Gradle resolution.
No cluster, provider lifecycle, HTTP validation, rollout, HPA controller or
Rust provider behavior was executed by this oracle. SDKs remain unchanged.

## Implementation follow-up

Current Rust environment fields use `BTreeMap`; CLI parsing also passes through
sorted JSON objects. Before building managed environments, preserve input order
through parsing, resolution, catalog serialization/reload and CLI submission.
An ordered field alone cannot correct ordering already lost by the CLI parser.
Keep exact CPU parsing and existing map equality behavior; no global JSON map
change or SDK modification is implied by this finding.

D23 partial deletion remains a separate approved lifecycle requirement, with
its [own acceptance cases](2026-12-03-kubernetes-partial-deprovision.md).
