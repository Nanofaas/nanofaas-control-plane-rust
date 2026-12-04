# Kubernetes credential source refresh implementation plan

Status: credential-only extraction and private source-backed 401 facade accepted.
Facade verification: 1,075 core tests passed, one ignored; final focused follow-up
17 passed. See ../../reviews/2026-12-04-kubernetes-source-facade-root-review.md.
DeepSeek implements bounded assignments at xhigh; Codex independently reviews.

**Goal:** Re-evaluate kubeconfig/service-account token sources on HTTP 401,
preserving the original endpoint, TLS snapshot and selected context identity.
**Architecture:** Extend the existing SharedTokenClient generation and refresh
mutex. For source-backed bearer auth, prefer retaining its native transport and
publishing a sensitive Authorization HeaderValue in existing Current; the
facade applies it per attempt. Reuse bootstrap selection, not another parser or
client owner. Verify this simpler path before implementing config reconstruction.
**Tech stack:** Existing kube, Tokio and HTTP facade. No new resolved package is
needed; promoting the already-locked secrecy 0.10.3 to a direct dev dependency
for `ExposeSecret` is authorized if required. This avoids serializing credentials
through JSON and does not change the normal core graph.
**Spec:** ../specs/2026-12-01-rust-port-design.md and approved D26. D28 trust policy and private bootstrap are accepted; the single-snapshot
blocker is closed (see the 2026-12-04 bootstrap root review).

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

- [x] Resolve the source extraction interface from the analysis before edits.
  Initial bootstrap and token-only refresh must not acquire separate state.
- [x] Test inline kubeconfig token replacement, kubeconfig
  disappearance to SA, appearance after SA bootstrap, empty replacement and
  malformed replacement. Assert actual Authorization sequence and request count.
- [x] Cover context pinning across source transitions and original endpoint
  retention, including client certificate/key file changes for mutual TLS.
  Changing a CA file alongside the token must not silently replace
  trust or invalidate an otherwise usable existing trust snapshot.
- [x] Implement the minimal shared path and extend existing refresh ownership.
  Static explicit credentials/basic auth retain their evidenced precedence.
  Unsupported plugin modes remain explicit outstanding scope.
- [x] Verify concurrent 401s publish once for a successful refresh and old request
  owners remain valid. Review cancellation: no await under the refresh guard;
  existing shared-path tests pass, no source-specific cancellation test claimed. Empty-token
  and failed reload paths do not publish a new generation or replay.
- [x] Run focused tests, existing management retry/timeout/watch tests, fmt and
  clippy; freeze source and report exact outcomes for independent root checking.

No pre-implementation runtime RED was captured. A later intentional mutation
re-enabling native retries failed the final budget test; restoring the guard
passed. The root review records this distinction and the test-only follow-up.

## Remaining gates

Proactive Bootstrap-source refresh is subsequently accepted; see
../../reviews/2026-12-04-kubernetes-proactive-refresh-root-review.md. Source clients
disable native token-file auth. Complete environment/property precedence, auth plugins,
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

## Root architecture review before implementation

- Deliver credential-only source extraction first, then the facade's 401
  publication/replay integration, with independent review between increments.
- Prefer replacing `State.config` plus `refresh_enabled` with a concrete
  `RefreshSource` enum (disabled, legacy token-file Config, bootstrap sources).
  Do not retain an unused Config and add a competing optional refresh owner.
  Active Authorization belongs only to Current; retain original selected context
  in the owned sources.context rather than duplicating it in another field.
- A new constructor should take explicit BootstrapSources, not arbitrary Config
  overrides. Native source loading yields an empty extra-header list. Existing
  explicit Config constructors retain their accepted behavior; do not silently
  declare custom Authorization headers unsupported as a new compatibility policy.
- Native `HeaderMap::extend` for `(HeaderName, HeaderValue)` appends values; it
  does not replace them. The generic extra-header configuration gate stays open.
- Native ConfigLoader is private. Share snapshot/merge logic and mirror only
  necessary selection of already-parsed data; do not create another parser.
- Java Basic eligibility requires nonempty username/password, while native kube
  checks presence. Eligible non-Basic source clients must clear unused Basic
  fields as well as native token/token_file to avoid a second auth layer.
- **Compatibility investigation verified:** the five-case original-Java oracle
  confirms inline token over auth-provider, exec may replace inline token,
  Basic over auth-provider, and ignored kubeconfig tokenFile. See
  tools/java-oracles/k8s-credential-precedence and the independent review
  docs/reviews/2026-12-04-kubernetes-credential-precedence-root-review.md.
  Preserve these observations rather than native kube's different precedence.
  These are initial-request observations, not proof of plugin refresh behavior.
  Plugin paths remain a public-integration gate; a bounded private extractor
  must identify unsupported paths explicitly, never select another credential
  silently. Existing explicit-Config constructors remain unchanged.
- Java's key-algorithm detection reads referenced key material but catches I/O
  failures. Retaining native transport avoids rereading TLS identity; verify
  observable error behavior instead of claiming Java performs no key reads.

## Facade integration review constraints

Reuse the accepted extraction helpers. Do not call full bootstrap on reload.
Initial kubeconfig credentials come from loaded Config.auth_info. Initial SA
credentials may read the explicit SA token path without re-evaluating the
kubeconfig list; no cross-file atomic snapshot is claimed. Native token-file
caching must not remain active behind a facade-owned credential.

Bootstrap/unsupported/header-mapping failures must remain non-transport errors.
In particular, do not wrap them in std::io::Error: the accepted management
retry classifier treats a direct Service(io::Error) as retryable transport.
Tests must assert no retry storm or generation publication after reload errors.

Use the existing response body until a replacement is available. Empty reload
returns the original 401 body. The next attempt overrides Authorization exactly
once; native extra-header extension appends, so verify there is only one value.
Retain transport identity and prove endpoint/CA/mTLS file changes do not cause
a new client construction or TLS-material read.

Native API feasibility for the later plugin increment is executable at
`python3 tools/kubernetes-native-auth-probe/run.py`: inline and synthetic exec
headers can be captured through ConfigExt::auth_layer without a Client or
network transport. This is not plugin compatibility acceptance; see the probe
README for the exact unverified scopes. Do not mix plugin implementation into
the current source-backed 401 assignment.

Proactive semantics are now covered separately by six original native Java
observations in tools/java-oracles/k8s-proactive-refresh: successful reload resets
the timestamp, empty reload does not, malformed reload fails before the request
is built, and static/Basic auth bypass reload. These constructor-timestamp probes
use ages 30/61 seconds and do not claim nanosecond boundary or HTTP integration
coverage. Implementation remains the task after the current 401 increment.
