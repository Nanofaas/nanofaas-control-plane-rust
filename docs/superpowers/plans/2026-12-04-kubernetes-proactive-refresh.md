# Kubernetes proactive source refresh implementation plan

Status: root independently reviewed original semantics and dispatched
implementation to the persistent DeepSeek session at xhigh.

**Goal:** Refresh source-backed credentials before sending a request when the
last successful refresh is more than 60 seconds old, preserving Java behavior.
**Architecture:** Add one timestamp to the existing Current snapshot and reuse
the existing refresh mutex, generation check and publication site. Keep the
native transport, bootstrap parser and management retry policy unchanged.
**Tech stack:** Existing std time, Tokio, kube and local HTTP/TLS fixtures.
**Spec:** ../specs/2026-12-01-rust-port-design.md and
../../architecture/README.md. DeepSeek implements at xhigh; Codex reviews and
independently verifies before accepting. No SDK or Java edits, VMs, normal
dependencies, public feature claims or speculative clock abstraction.

## Evidence and decisions

The original Fabric8 TokenRefreshInterceptor uses Instant.now (wall clock),
initializes its timestamp at client construction, and tests
`latestRefreshTimestamp.plus(1, MINUTES).isBefore(Instant.now())`.
Six executable observations are versioned in tools/java-oracles/k8s-proactive-refresh.
They cover fresh/expired, successful reset, empty retry, malformed input, static
token and Basic bypass. They are native interceptor/request-builder observations,
not NanoFaaS HTTP integration or exact-boundary runtime evidence.

Use SystemTime for the same clock semantics. A pure due predicate taking last/now
can test strict >60 seconds and a backwards wall-clock change without a global
clock override. Prefer making the existing support tests a child test module of
the client so they can seed its private timestamp directly, without a production
setter or clock API. A constructor-seeded timestamp is an acceptable alternative
if simpler. No minute-long sleeps, timer worker, new mutex or clock trait.

Successful nonempty reload updates the timestamp even if the token is unchanged,
including successful 401 refresh. Empty/error reload does not. Basic and explicit
Config paths retain existing behavior; this increment applies to Bootstrap sources.
Malformed proactive reload must return the typed non-transport error before any
request is sent. Noncloneable bodies still receive pre-send refresh and are never
collected merely to enable replay. Proactive refresh runs per management attempt
and watch send through the common execute_once path.

## Task — integrate into the existing refresh owner

Files: crates/control-plane/src/kubernetes_client.rs; focused support tests under
crates/control-plane/tests/support; minimal cfg(test) wiring only if necessary.
Keep bootstrap and dependencies untouched unless a concrete blocker is reported.

- [x] Root reviewed original source and shared-client code and settled wall-clock
  initialization/test-seam constraints without expanding the public API. Review
  DeepSeek's concise rationale alongside the implementation.
- [ ] Add and run failing behavioral tests before implementation: an expired
  client must send the rotated token on its first request, without waiting for401;
  malformed expired source must cause zero HTTP requests. Record actual failures.
- [ ] Add the timestamp to Current; refresh before the initial send only for a
  Bootstrap source whose timestamp is due. Reuse refresh(generation), retaining
  the old snapshot on an empty result. Update time only at successful publication.
- [ ] Verify fresh source ignores rotation, expired reload resets age, same-token
  success also resets age, and empty/error reload remains due for a later repair.
- [ ] Verify 401 success resets age after a proactive empty reload. Use an existing
  response gate to rotate the file between the initial send and the 401 response;
  the next request must not reload a newly malformed file. No production hook.
- [ ] Verify pure due predicate at 60s, 60s+1ns, younger time and backwards time;
  verify Basic bypass, concurrent successful publication, noncloneable body and
  watch pre-send behavior. Reuse fixtures rather than building another server.
- [ ] Run focused tests plus existing source/management/watch tests, fmt and
  all-target Clippy. Freeze source and report exact outcomes/limitations.
- [ ] Root reviews ownership, error propagation, timestamp publication and actual
  test discriminators; run full core suite and architecture gate independently,
  verify SDK hashes, then version acceptance and continue plugin/config integration.

## Review focus and remaining gates

No native token-file timer may compete with facade-owned timing. No synchronous
Current lock spans file I/O or await. A stale generation must reuse the newly
published credential/time, not reload and publish another authority. The ordinary
async timeout does not make synchronous filesystem I/O preemptible; do not claim
otherwise. Do not equate paused Tokio time with the wall clock.

Exec/OIDC, complete environment/header encoding, public provider/catalog/D23,
generation-fenced invocation dispatch and provider footprint remain open. No
scope reduction or new compatibility exception is authorized by this increment.
