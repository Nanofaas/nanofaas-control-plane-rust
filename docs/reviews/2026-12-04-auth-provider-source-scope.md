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
   timestamps beyond signed 32-bit seconds. Source currently uses the standard
   Base64 decoder and casts exp to Integer; these are investigation targets,
   not demonstrated bugs or approved behavioral deviations in this review.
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
