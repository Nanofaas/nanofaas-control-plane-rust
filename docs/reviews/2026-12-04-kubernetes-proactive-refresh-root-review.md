# Proactive credential refresh — independent acceptance

2026-12-04. Accepted for the private Bootstrap-source client. Public Kubernetes
integration, exec/OIDC, environment/header completeness and footprint remain open.

## Behavior and ownership

One SystemTime field in Current records the last successful publication. A pure
predicate implements strict age >60 seconds, including backwards wall-clock
behavior. Before each execute_once send, Bootstrap sources reuse the existing
refresh mutex, generation check, parser and publication site. The same-token and
401 success paths update the timestamp there; empty/error reloads do not.

No new dependency, lock, background task, clock trait, credential owner or native
transport is introduced. Native retries remain disabled under the management
facade. Current's synchronous lock covers only snapshots/publication, not disk
or network I/O. Synchronous source reads remain non-preemptible by async timeout;
this increment does not claim otherwise.

Root chose a child test module for private timestamp seeding. The support-file
wiring moved from lib.rs into kubernetes_client.rs; no production clock setter
or alternative constructor was needed. Existing architecture fixtures and actual
source extraction continue to pass after this move.

## Evidence

Root read the original TokenRefreshInterceptor and HttpClientUtils construction
path and reviewed the six published native-Java observations. They establish
wall-clock comparison, success/empty/error behavior and Basic/static bypass;
the exact 60-second equality comes from source inspection, not a live minute-long
Java test. Rust tests use deterministic timestamps and the actual local facade.

DeepSeek's initial behavioral RED was 17 passing / two failing tests: stale-first
then rotated replay instead of a rotated first send, and malformed input reaching
HTTP instead of returning the credential error before send. Root corrected the
malformed fixture to return a valid Deployment if contacted. A later deliberate
mutation disabling pre-send refresh failed that test with unexpected success;
root inspected the actual output. Restoring it passed all 29 focused tests.

The focused suite additionally verifies fresh-source bypass, exact boundary and
backwards time, same-token success reset, empty/error recovery, Basic bypass,
concurrent publication, noncloneable-body first send, watch handshake, and 401
success resetting age after an empty proactive reload. The latter uses an existing
response gate to rotate credentials between send and 401; no clock framework or
minute-long sleep is introduced. Watch evidence concerns the handshake; it is
not a new claim about complete watcher behavior.

Root independently ran:

```sh
cargo test -p nanofaas-control-plane --locked --offline --no-default-features
cargo fmt --all -- --check
cargo clippy -p nanofaas-control-plane --locked --offline --all-targets \
  --no-default-features -- -D warnings
sh scripts/check_architecture.sh target/architecture-evaluation/proactive-root
```

Results: 1,087 passed, zero failed, one ignored across 60 suite summaries. Fmt and
Clippy passed. Architecture: 14 legal dependency profiles and 15 source fixtures,
no rule violations/fatal extraction diagnostics; 4,200 unknown references remain
unverified. Source/manifests/lock hashes stayed unchanged during verification.
SDK comparison checked 262 files, zero changed/missing. No VM, remote application
test, new core dependency or public feature was used.

Client SHA-256: `48f32cd6dc6485b535cd4218b84cf3381498c0c7ce031bf87b8ea1d55b27a427`.
Support tests: `24456fb2df127c80c7079577585b8348deec13f268e5622ce11ccaf95e89225d`.

## Limits and next step

Explicit Config helper constructors retain their previous behavior, including
native token-file timing; no new proactive-parity claim is made for those internal
paths. Source-backed clients clear native token-file auth, so it cannot compete
with this refresh owner. Public wiring must use the reviewed source path.

Java's behavior for 401 on a noncloneable request is unverified, not an accepted
compatibility exception. Rust still never collects such a body merely to replay.
Exec support is next, including corrected diagnostics under D29/Java issue #303;
explicit rejection today is not claimed as completion of that work.
