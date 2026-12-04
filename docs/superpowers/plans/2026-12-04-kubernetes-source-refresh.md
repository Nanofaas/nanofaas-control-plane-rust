# Kubernetes credential source refresh implementation plan

Status: draft for root review of DeepSeek's analysis; not dispatched for code.
DeepSeek implements bounded assignments at xhigh; Codex independently reviews.

**Goal:** Re-evaluate kubeconfig/service-account token sources on HTTP 401,
preserving the original endpoint, TLS snapshot and selected context identity.
**Architecture:** Extend the existing SharedTokenClient generation and refresh
mutex. For source-backed bearer auth, prefer retaining its native transport and
publishing a sensitive Authorization HeaderValue in existing Current; the
facade applies it per attempt. Reuse bootstrap selection, not another parser or
client owner. Verify this simpler path before implementing config reconstruction.
**Tech stack:** Existing kube, Tokio and HTTP facade; no new dependencies.
**Spec:** ../specs/2026-12-01-rust-port-design.md and approved D26. D28 trust policy is approved; its private implementation still awaits
acceptance after the single-snapshot bootstrap blocker is closed.

## Constraints and evidence

Java and SDK sources remain read-only. All execution tests run locally. Keep
the provider private under cfg(test); no public feature claim or cluster test.
Read the pinned original TokenRefreshInterceptor and Config.refresh. Published
tools/java-oracles/k8s-auth-refresh and k8s-auth-source-refresh establish actual
401 behavior and source transitions. Do not equate native token-file refresh
with this contract or claim proactive refresh without a separate verification.

Original Config.refresh constructs configuration, not a TLS trust manager.
Only its effective token is copied into the existing client configuration.
The initial selected context must remain pinned across temporary SA fallback.
Native client reconstruction also rereads client-certificate/key paths through
Config.identity_pem: preserving only root_cert is not sufficient for mutual TLS.
Keeping the same native transport avoids this reread entirely. If rebuilding
is necessary, snapshot identity material first; do not claim unchanged TLS
without verifying it.
An empty replacement returns the original 401 without replay; a parse failure
returns the load error. A second 401 is not refreshed again in the same attempt.

## Files and ownership

- kubernetes_bootstrap.rs: share file selection/merge/context resolution with
  a credential-only path if needed. Avoid loading unused CA/key files on token
  refresh. Keep native relative auth paths and D26 validation.
- kubernetes_client.rs: one refresh mutex and Current generation publication;
  one existing execute_once path for management and watch requests. Source
  bearer clients must clear native token/token_file auth before initial native
  construction so native caching cannot compete with the facade. Preserve
  other supported authentication modes and existing non-source constructors.
  Mark injected HeaderValue sensitive and replace any previous Authorization
  on replay. Do not retain duplicate token state. Retain the
  original response until a nonempty replacement is known. Publish nothing on
  parse/build failure. Do not hold the synchronous Current lock during I/O.
- tests/support/kubernetes_client.rs or a focused adjacent support test file:
  use existing loopback fixtures, synthetic credentials and request recording.
  Reuse generation observer to verify concurrent refresh coalescing.

## Task 1 — Prove and implement source-aware 401 refresh

- [ ] Resolve the source extraction interface from the analysis before edits.
  Initial bootstrap and token-only refresh must not acquire separate state.
- [ ] Write failing tests for inline kubeconfig token replacement, kubeconfig
  disappearance to SA, appearance after SA bootstrap, empty replacement and
  malformed replacement. Assert actual Authorization sequence and request count.
- [ ] Cover context pinning across source transitions and original endpoint
  retention, including client certificate/key file changes for mutual TLS.
  Changing a CA file alongside the token must not silently replace
  trust or invalidate an otherwise usable existing trust snapshot.
- [ ] Implement the minimal shared path and extend existing refresh ownership.
  Static explicit credentials/basic auth retain their evidenced precedence.
  Unsupported plugin modes remain explicit outstanding scope.
- [ ] Verify concurrent 401s publish once for a successful refresh, old request
  owners remain valid, and cancellation releases the refresh lock. Empty-token
  and failed reload paths do not publish a new generation or replay.
- [ ] Run focused tests, existing management retry/timeout/watch tests, fmt and
  clippy; freeze source and report exact outcomes for independent root checking.

## Remaining gates

Proactive Java threshold strictly greater than 60 seconds, native token-file
refresh overlap, complete environment/property precedence, auth plugins,
public provider/catalog/D23, generation-fenced invocation dispatch and provider
footprint remain separate tasks. This plan is not their acceptance.

Root analysis review: use String.into() for inferred SecretString (existing
From<String> implementation), not a JSON round trip. Put any later refresh
timestamp in existing Current rather than a second lock. Initial Basic/static
eligibility is distinct from extracting tokens from a reloaded config. Native
50-second token-file caching must be disabled from initial source-backed
construction if the facade owns refresh timing, not only after the first 401.

Root source evidence for retaining transport: kube-client5.2 config_ext.rs
auth_layer returns None for Auth::None/Certificate; builder installs the layer
optionally. With bearer auth disabled natively, the existing facade can set
Authorization without recreating TLS configuration or connection pools. Verify
extra-header precedence and initial empty/no-token behavior rather than assuming
all paths are equivalent. This is a candidate simplification, not a verified
implementation or a new compatibility exception.
