# Credential-only extraction — independent acceptance

2026-12-04. Accepted as a private foundation, not a public provider or completed
401 refresh. DeepSeek implemented at xhigh; Codex reviewed and ran independent
checks against frozen source hashes.

## Behavior and ownership

Bootstrap and credential reload share the existing captured-file selection,
native YAML merge and context decision. Reload selects only the context/user;
it does not construct a client, validate the cluster or read TLS files.
Initial inline credentials can be extracted from the already-loaded AuthInfo.
Service-account token buffers are moved into the result rather than copied.
There is no new long-lived state, lock, task, parser or transport owner.

The result distinguishes token, empty credentials and explicitly unsupported
exec/auth-provider paths. Inline/provider/exec selection follows the original
Java observations; kubeconfig tokenFile is ignored. Basic eligibility is
separate from extracting the effective token after reload. These unsupported
private paths remain work to complete before public acceptance, not scope cuts.

Root corrected a test that wrongly expected failure when the original context
still existed under a changed current-context. The test now checks the original
token and separately removes that context to test approved D26. Root also
removed full AuthInfo cloning and an extra service-account buffer copy, and
required reuse of selection/context logic and the initial AuthInfo helper.

Evidence: [precedence oracle](../../tools/java-oracles/k8s-credential-precedence/README.md),
[refresh-context oracle](../../tools/java-oracles/k8s-refresh-context/README.md),
and existing source-transition/401 oracles. All use synthetic local inputs.

## Verification

```sh
cargo test -p nanofaas-control-plane --locked --offline --no-default-features
cargo fmt --all -- --check
cargo clippy -p nanofaas-control-plane --locked --offline --all-targets -- -D warnings
sh scripts/check_architecture.sh
```

Independent full core: **1,058 passed, zero failed, one ignored**. Fmt and
Clippy passed. Architecture gate: fourteen legal dependency profiles and fifteen
source fixture tests passed; no source-rule violations/fatal extraction errors.
The 4,020 unknown references are explicitly unverified, not resolved by a pass.
SDK comparison: 262 checked, zero changed/missing. The only lockfile change adds
the already-resolved secrecy 0.10.3 as a direct dev edge; normal core graphs are
unchanged. No new package, optional feature or remote test.

DeepSeek's initial stub run failed 18 new tests with not-yet-implemented panics;
62 existing bootstrap tests passed. Final focused bootstrap: 81 passed; broader
Kubernetes filter: 266 passed. Root inspected the diff and original evidence,
not just the agent's green summaries.

Frozen source hashes, unchanged before/after independent checks:

- bootstrap: `1a86331b2fccb4c172fa0165fa387dd4e260a2cb9606d8ee5f2166a6ded28f4f`
- support tests: `2a2a1048d196462a580f73d2359267daf2b644e9a4f5635602bd2868286d4b6a`
- control-plane manifest: `e862ba33840d1df0156f0b39323c495294a2f0442bf0f8da85f04023ce0cff7b`
- lockfile: `39baec9df081ef1df7a25fce3afd499da3bb86018565cd937405bb845a6f841e`

## Remaining gates

Actual source-backed constructor, 401 publication/replay, proactive timing,
header encoding (including non-ASCII SA bytes), plugin execution, complete
configuration precedence and TLS identity retention through refresh remain
unaccepted. Existing explicit-Config constructors are untouched. Full bootstrap
still validates transport inputs; credential reload deliberately does not.
No atomic snapshot across kubeconfig, CA and service-account files is claimed.
