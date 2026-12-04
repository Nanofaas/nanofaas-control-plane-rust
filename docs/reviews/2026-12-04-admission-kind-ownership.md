# A2 — admission-kind ownership

2026-12-04. Behavior-preserving root refactor ahead of provider dispatch wiring.
`capacity` depended on invocation only for the Sync/Async enum used by admission
metrics, while invocation already depends on the capacity authority. The enum
now lives in capacity. `invocation::InvocationKind` remains a public re-export
of exactly the same type; its private readable-with-key policy stays in
invocation. No variants, methods, derives, state owners, locks or dependencies
change. No new module or trait is introduced.

Verification on the refactor before credential-extraction implementation:

```sh
cargo fmt --all -- --check
cargo test -p nanofaas-control-plane --locked --offline --no-default-features
cargo clippy -p nanofaas-control-plane --locked --offline --all-targets \
  --features async-queue,sync-queue,concurrency-control -- -D warnings
sh scripts/check_architecture.sh
```

Full core suite: 1,039 passed, zero failed, one ignored. All-target Clippy with
both queues and concurrency control passed; existing consumers compile through
the unchanged public path. No new behavior test duplicates an enum relocation.
The existing capacity tests also passed independently (14 tests).

Manual source review confirms removal of capacity's only invocation reference.
The architecture entry passed its 15 source fixtures and 14 dependency profiles.
It checks the existing v2 rules and feature profiles; it
is not a new whole-program acyclicity proof. A3's pure-policy/governor coupling
remains separately recorded. SDK sources are untouched.
