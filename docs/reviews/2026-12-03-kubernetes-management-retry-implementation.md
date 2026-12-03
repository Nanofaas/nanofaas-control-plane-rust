# Kubernetes management retry foundation — independent acceptance

DeepSeek implemented the bounded assignment at xhigh. Codex reviewed the sources, reproduced additional original-Java behavior, corrected four independently failing regressions and verified the final sources. This is a private cfg(test) foundation, not a public provider or complete management transport parity.

The explicit management constructor disables kube native retries and reuses the existing shared facade. The original constructor preserves native policy. The management loop allows an initial attempt plus10 retries, with100/200/400/800/1600/3200ms backoff capped at3200ms. It retries429 and status codes>=500, including replayable POSTs, and eligible transport failures before response headers. Existing coalesced401 refresh remains per attempt. It never collects noncloneable request bodies to enable retries, drops retry responses before waiting and owns timers in the request future.

Approved D24 is implemented here: the actual wait uses max(backoff, valid first Retry-After). Numeric seconds and date observations are compared against original Fabric8 evidence. Calendar resolution uses existing Jiff; no new dependencies. Negative/past hints reduce to zero before max, preserving the effective delay. The original Java helper accepts Arabic digits, but those are outside readable ASCII HTTP-header input; this helper-only observation is documented rather than claimed as wire parity.

## Independent findings and corrections

- Four root tests initially failed: day32 incorrectly clamped to month-end, short timezone+19 escaped the18-hour bound, malformed HTTP did not retry, and TCP reset did not retry. All four now pass. Original Fabric8 parser observations and original Java socket probes reproduce the expected outcomes.
- Root strengthened TLS testing to use an explicit synthetic trust anchor with certificate verification enabled. The untrusted peer receives one attempt, and the trusted connection succeeds. The fixture now owns one joined task instead of detached connection tasks, checks bounded request headers and response writes, and has finite client deadlines.
- Root removed redundant clock/date work for transport retries and nonreplayable bodies, simplified trust-error traversal, and preserved Fabric8's exact status>=500 predicate.
- Review during implementation also corrected tests that observed cancellation before the retry timer expired, used500 to test native retry suppression even though kube does not retry500, and accidentally skipped the intended401→500→200 sequence.

## Verification

Final independent core: **878 passed,0 failed,1 ignored**, including26 focused retry tests; fmt/clippy clean. The normal core dependency tree and262 SDK hashes are unchanged. Before/after source hashes match the committed candidate. [Evidence](../testing/m4-kubernetes-management-retries.json). Commands are the isolated core test, fmt and clippy commands from the bounded plan, with locked/offline Cargo and the local toolchain.

Original evidence: [50 parser assertions](../../tools/java-oracles/k8s-retry-after-parser/README.md), [two raw transport retry scenarios](../../tools/java-oracles/k8s-raw-transport-retry/README.md), and the earlier [Retry-After timing bug](../../tools/java-oracles/k8s-retry-after/README.md). These are local original-binary/source probes with synthetic inputs, not a real cluster.

## Remaining integration gates

Failures while consuming a response body occur beyond this facade's send/header retry loop. Full Java body-consumption and timeout behavior must be mapped before public management parity is claimed. Bootstrap/source discovery, inline kubeconfig token refresh, watch lifecycle, provider/catalog integration and D23 remain open. No new release footprint was measured. Fixed-auth management mode adds the existing bounded facade buffer/worker; no third client layer or per-request retry task was introduced.

Follow-up original-Java evidence: the [response-body boundary probe](../../tools/java-oracles/k8s-response-body-boundary/README.md) verifies that truncated201 bodies and complete but incompatible JSON fail after one POST, without native management replay. This agrees with the Rust facade's send/header boundary in source; it removes the assumption that body failures require a new buffering/retry layer. An explicit Rust integration regression and full timeout mapping remain gates.
