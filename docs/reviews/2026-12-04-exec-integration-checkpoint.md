# Exec integration: independent verification checkpoint

Status: private Task 2 integration accepted after independent checks and
comparison with the frozen agent delivery.
This does not enable a public provider or establish a product requirement for
additional authentication features. See kubernetes-product-scope review.

Root's initial behavioral RED was eight constructor failures with Unsupported
Exec. An intermediate integration failed compilation in agent-owned bootstrap
tests (missing import/module qualification); those were corrected before GREEN.

Root reran locally on 2026-12-04:

- `cargo test -p nanofaas-control-plane --locked --offline --no-default-features --lib exec_integration`: 8 passed.
- `cargo test -p nanofaas-control-plane --locked --offline --no-default-features`: 1121 passed, zero failed, one ignored across 60 summaries.
- `cargo fmt --all -- --check`: passed.
- `cargo clippy -p nanofaas-control-plane --locked --offline --no-default-features --all-targets -- -D warnings`: passed.
- `sh scripts/check_architecture.sh target/architecture-evaluation/exec-integration-architecture`: passed named rules and 15 checker fixtures; 14 normal/build dependency profiles each contain 110 packages and no forbidden dependencies. Dev dependencies are excluded from that graph assertion.
- Existing SDK hash comparison: 262 checked, zero changed/missing.

Source analysis reports 4301 unknown references, explicitly unverified. These
checks do not prove all module edges, macro expansion, test-support internals,
or runtime ownership. No new footprint or real-cluster claim.

The eight independent integration cases cover initial single execution,
malformed-output fallback, empty-token/provider/Basic precedence, empty refresh
without publication, concurrent 401 and proactive refresh coalescing, actual
management-timeout child cancellation and subsequent progress, and initial
client certificate with unchanged TLS on credential-only refresh.

Reviewed implementation retains one concrete resolver over selected AuthInfo,
without a new credential cache or selection enum. SharedTokenClient remains
the credential/generation/refresh-lock owner. Initial construction clears exec
before native client creation; refresh keeps the native transport snapshot.

Logs are disposable output under target/architecture-evaluation, prefixed
exec-integration-root and exec-integration-architecture; commands above reproduce
the checks without relying on .local. The local SDK comparison is a supplemental
workspace check, not a standalone CI command. Root compared all five delivered file hashes with the checked snapshot; all
matched. No source changes followed the reported verification.

## Accepted source hashes

- `crates/control-plane/src/kubernetes_bootstrap.rs`: `e40777ec7c4cf6b3d0f6fc4caf8579a966ee22e86ee551d29f3090219248f795`
- `crates/control-plane/src/kubernetes_client.rs`: `be3b8b4601626b38828e8fe38c16f458713424d0e169150fac3877047b64b704`
- `crates/control-plane/tests/support/kubernetes_bootstrap.rs`: `119b8369a24a31f5201e62f72813a5f50d0d2576200f68c5b2ba2cb49fbe3f0d`
- `crates/control-plane/tests/support/kubernetes_source_facade.rs`: `1e82cd86e73f032d52096c6cc95d9b32d548beeb700bd894a15bc615a0623f92`
- `crates/control-plane/tests/support/kubernetes_exec_source.rs`: `48012b5c13aa96f2e5f6c44f8fe4a2d79f08e351cc969e8df06a8a6299de0591`
