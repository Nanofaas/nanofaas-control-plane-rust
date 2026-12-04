# Source-backed credential facade — independent review

2026-12-04. Accepted after independent review, limited to the private `cfg(test)`
Kubernetes foundation. SDKs and public feature availability are unchanged.

## Architecture and corrections requested

The facade owns credential generations in its existing `Current` snapshot and
serializes refresh with its existing async mutex. `RefreshSource` replaces the
old Config/boolean pair; it does not add another credential authority. Bootstrap
owns source selection and parsing. The client owns header publication and replay.
Source refresh retains the native transport and its original endpoint, CA and
client identity. No new dependency, trait, crate or production task is needed.

Root requested one refresh/publication method shared by legacy token-file and
bootstrap sources, and one replay path. Separate source-result abstractions and
duplicated publication were removed. The source constructor accepts paths only;
tests must exercise actual bootstrap rather than inject Config overrides.

Root found that native `Config` defaults enable retries. The initial candidate
constructed a source client without disabling them, stacking native retries
under the facade's management policy. This is a Rust candidate defect, not a
demonstrated Java bug. Acceptance requires disabling native retries and a
behavioral negative control that detects re-enabling them. The first proposed
429/503/200 sequence was rejected: both implementations send three requests,
so it cannot prove which layer owns retries. Exhaust the retry budget instead.

## Lock and lifecycle review

The synchronous Current mutex protects snapshot/publication only; file parsing,
client construction and HTTP sends occur outside it. The refresh mutex has one
await at acquisition and no await while held. Cancellation cannot suspend source
reload halfway through publication; synchronous file operations are not made
preemptible by the async timeout. Empty/error reloads publish nothing. Successful
stale-generation callers reuse the published snapshot. Original 401 responses
are retained until a usable replacement exists; noncloneable bodies are not
collected for replay.

Existing shared-client cancellation tests cover the common execution machinery;
they do not constitute a dedicated source-file cancellation test. This review
does not claim that an import checker proves locking or lifecycle correctness.

## Independent verification

Root ran these commands with the pinned toolchain, locally:

```sh
cargo test -p nanofaas-control-plane --locked --offline --no-default-features
cargo fmt --all -- --check
cargo clippy -p nanofaas-control-plane --locked --offline --all-targets \
  --no-default-features -- -D warnings
sh scripts/check_architecture.sh target/architecture-evaluation/source-facade-root
```

The full suite passed: 1,075 tests, zero failures, one ignored, across 60 suite
summaries. Fmt and all-target Clippy passed. Source/manifests/lock hashes stayed
identical throughout those checks. Architecture checks passed 14 legal feature
profiles and 15 source fixtures with no rule violation or fatal extraction
diagnostic; 4,147 unknown references remain explicitly unverified. SDK comparison
checked 262 files with zero changed/missing. No normal dependency was added.

DeepSeek's deliberate negative control removed only the source constructor's
`default_retry = false`. The retry-budget test failed with an unexpected
successful Deployment: native retries consumed the queued 200 after the eleven
responses that should exhaust the facade budget. Restoring the guard passed the
17 focused tests. Root inspected this actual failure output. No runtime RED
before implementation was captured; the later negative control is not presented
as a pre-implementation run.

Root then tightened one existing test: keep the source token unchanged while
returning two 401s, asserting two identical Authorization headers and one
generation publication. Previously it rotated the token and therefore did not
prove the report's same-token claim. Only that test changed after the full run;
the final focused suite passed all 17 tests, and fmt/all-target Clippy passed
again. Production code remained unchanged. This bounded follow-up completes
acceptance; it is not described as another full-suite run.

HTTP/TLS fixtures cover actual Authorization values, concurrent publication,
empty/error recovery and noncloneable bodies. The mTLS fixture closes connections
and observes the original client certificate on all three new connections after
endpoint/CA/key source changes. This is local transport evidence, not a real
Kubernetes cluster or public provider integration test.

Remaining gates: proactive refresh, complete environment/header behavior,
exec/OIDC and Basic-with-plugin configurations, public provider/catalog/D23
integration, generation-fenced dispatch and provider footprint. Temporary plugin
rejection in this private increment is not a permanent compatibility decision.
