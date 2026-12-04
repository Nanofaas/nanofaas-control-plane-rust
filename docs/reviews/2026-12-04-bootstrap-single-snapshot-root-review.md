# Private bootstrap acceptance: D26, D28 and single-snapshot parsing

2026-12-04. The final private bootstrap is accepted after independent review.
The D26/D28 foundation is recorded separately in `908b508`; the following A1
correction removes its check/reopen race. Acceptance applies to the combined
result, not to exposing the intermediate snapshot publicly.

## Behavior and architecture

Explicit kubeconfig/service-account inputs use native YAML parsing, native
first-wins merge/context behavior with approved D26 validation, and approved D28
trust: a supplied bundle is exclusive and must contain valid certificates;
without one, platform trust remains. The strict PEM path catches incomplete or
malformed trailing certificate blocks before native conversion can ignore them.

A1 reads each selected kubeconfig once, decodes its owned bytes and calls native
`Kubeconfig::from_yaml`. It preserves native `dir.join` rebasing of CA, client
certificate/key, token-file and path-containing exec commands; bare executable
names and absolute paths remain unchanged. No YAML parser, dependency, trait,
client, cache, lock or task was added. The small decoding/rebasing adapter is
necessary because native `read_from` reopens the file and indexes odd UTF-16
chunks unsafely. Root compared the adapter with the pinned kube-client 5.2.0
implementation and requested reuse of one field-rebasing helper.

This is one kubeconfig byte snapshot, not an atomic multi-file snapshot. Strict
CA parsing and native configuration conversion separately read CA material;
native client construction/authentication can later read referenced identity/token
files. Service-account files are separate too. Source refresh must preserve the
original transport/TLS identity and avoid validating unused CA files on token
reload; that work remains separate.

## Evidence

Eight deterministic tests cover replacement/removal after capture, the exact
odd-UTF-16 replacement interleaving, supported encodings, invalid code units,
relative/absolute/bare paths and multi-document precedence. Temporarily restoring
the old reopening behavior made four capture tests fail, including the native
index-out-of-bounds panic. The implementation was restored before verification.

Root ran the final, stable source independently:

```sh
cargo test -p nanofaas-control-plane --no-default-features --locked --offline
cargo fmt --all -- --check
cargo clippy -p nanofaas-control-plane --all-targets --locked --offline -- -D warnings
sh scripts/check_architecture.sh
```

Results: **1,039 passed, 0 failed, 1 ignored**, including integration binaries;
fmt/Clippy passed; all 14 legal dependency profiles and 15 source-rule fixture
tests passed. Source rules v2 report no violations/fatal diagnostics and 3,969
non-fatal unknown references explicitly marked unverified. Product source hashes
were identical before/after the run; 262 SDK files unchanged. An initial run
inside the socket-restricted sandbox failed on loopback bind permissions and was
discarded; the authorized local loopback run above passed. No remote tests/VMs.

Final SHA-256:

- `kubernetes_bootstrap.rs`: `22b36851a833967698d2a452f73fa9c2a4756b0d51609ac94331c0e3424bed98`
- `tests/support/kubernetes_bootstrap.rs`: `2ac2eadac45919dc534611b417b7db943b63a529dd0e85358ca5b159d4d312f4`

## Scope remaining

Bootstrap/provider code remains private under cfg(test). No Kubernetes dependency
enters the core normal/build graph, and this result is not a public provider,
real-cluster, source-refresh, proactive-refresh or final footprint claim. A1 is
closed; credential source refresh is the next bounded task. Existing architecture
debt remains prioritized in `docs/architecture/debt.md`.
