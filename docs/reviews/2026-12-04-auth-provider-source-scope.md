# Auth-provider follow-up: source review, not runtime acceptance

Scope: original Fabric8 8.0.0 `KubeConfigUtils`, `TokenRefreshInterceptor` and
`OpenIDConnectionUtils`, the API artifact pinned by the existing Java oracles.
This review prepares the task after exec; it does not authorize replacing the
current exec assignment or claim that OIDC is implemented.

## Responsibilities to preserve

`KubeConfigUtils.mergeKubeConfigAuthProviderConfig` selects a nonempty
`access-token`, then a nonempty `id-token`, from a nonnull config map. This
selection does not require the provider name to be `oidc`. The enclosing auth
branch runs only when inline token is empty and auth-provider is present.

`TokenRefreshInterceptor` owns the remote-refresh decision: provider name equals
`oidc` ignoring case and `idTokenExpired` is true. Before requests, absence of an
effective token with remote refresh applicable produces `Bearer invalid`. Basic
authentication bypasses refresh. Refresh uses the newly loaded provider config,
while the remote resolver receives the retained original Config for persistence
and fallback CA selection. Nonempty returned credentials update the original
active token and timestamp; an empty result does not.

`OpenIDConnectionUtils` owns discovery, token exchange and persistence. A
nonnull refresh-token enables remote refresh. It obtains discovery metadata,
then posts refresh_token, grant_type, client_id and client_secret, also adding
Basic authorization. It reads id_token from the result, falling back to the
original provider token when the response lacks one. It writes token fields
to the retained Config and, when available, the original auth-user file.
Consequently, a static-token-only implementation cannot close the provider gate.

## Next evidence required

Use original code with synthetic credentials and local HTTP/TLS fixtures before
settling the Rust implementation:

1. Provider-name/config-null/access-token/id-token precedence, including ignored
   provider plus exec and Basic precedence. Reuse source selection, not another
   parser or retained selector.
2. Expiry boundary (ten-second margin), malformed payload, Base64URL payload and
   timestamps beyond signed 32-bit seconds. The Base64URL and wide-integer
   defects are now reproduced: see D32 below. Exact expiry-boundary and
   malformed-input runtime evidence remain pending.
3. Discovery/token wire requests, unsuccessful/malformed responses, absent and
   rotated refresh tokens, and persistence when the selected user/file changes.
4. CA source fallback, missing CA, explicit identity-provider CA and local TLS;
   keep Kubernetes transport identity separate from identity-provider trust.
5. Cancellation, source refresh coalescing, persistence failure, diagnostic
   redaction and no duplicate active-token owner. Current source logs response
   bodies/parse exceptions in some failure paths; verify synthetic leakage
   before filing a defect, rather than assuming every response is sensitive.

KISS direction: static extraction belongs in bootstrap's existing selected-auth
path; any asynchronous remote resolver is private and concrete. Shared client
generation/publication stays authoritative. Source-file persistence needs an
explicit owner and tests; do not smuggle a second credential cache into a native
auth middleware. Reuse resolved HTTP/TLS/form/JSON facilities where compatible;
justify any dependency change against the core graph and edge footprint.

No new exception to architecture rules, SDK edit, real credentials or remote
application test is implied. Runtime evidence and bounded implementation plan
remain required after exec acceptance.

## D32 — correct OIDC expiration decoding

Root reproduced four original classifier cases twice, including two controls.
Future exp 1893456000 is correctly unexpired; the same exp with a valid payload
containing Base64URL `_` is incorrectly expired. Future exp 4102444800 is also
incorrectly expired; past exp 946684800 is correctly expired. Versioned driver,
runner, source scope and reproduction commands:
`tools/java-oracles/k8s-oidc-expiry`. No HTTP, signature or authorization claim.

Reported [Java #306](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/306).
The [JWT standard](https://www.rfc-editor.org/rfc/rfc7519.html) specifies
Base64URL and NumericDate without a signed-32-bit ceiling. Rust must decode
URL-safe payloads and preserve numeric expiration range while retaining the
ten-second margin. This is authorized by the standing demonstrated-bug policy.
No additional JWT/signature-validation framework is required for an outgoing
refresh hint. Status: correction required for the upcoming OIDC increment,
not implemented or accepted yet; SDKs unchanged.

## D33 — absent OIDC CA uses the client default trust

Root reproduced the original resolver with its JDK HTTP client and a loopback
issuer, then replayed the versioned runner. With refresh enabled and no provider
or fallback CA, Java throws NullPointerException at Base64.Decoder.decode before
any request. With an explicit empty CA string the same harness completes GET
discovery and POST exchange and updates in-memory id/refresh tokens. With no
refresh token it returns the original token without HTTP or error.

Evidence: `tools/java-oracles/k8s-oidc-refresh`, three cases, 16 pinned original
JARs, no modified original source. Reported
[Java #307](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/307).

For Rust, absence of both CA sources must preserve client default/system trust,
not decode a null value. A supplied invalid bundle is a separate condition;
the empty-string control is not a requested trust-policy change. This fixes the
demonstrated crash under standing authorization and adds no insecure fallback.
The probe covers real local HTTP and in-memory token publication, not TLS
verification or on-disk persistence. Those remain acceptance requirements for
the future OIDC integration. Correction is recorded, not implemented yet.
