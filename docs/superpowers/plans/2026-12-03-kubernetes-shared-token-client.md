# Shared Kubernetes token-file client — bounded implementation plan

DeepSeek implements at xhigh; Codex reviews and verifies independently. Continuous execution is authorized. This is a private foundation within M4 task2, not completion of bootstrap/authentication compatibility.

## Goal and scope

Provide a native `kube::Client` facade shared by existing Api clones and ResourceManager operations. With an explicit Config whose effective authentication is token_file, a401 rebuilds the inner client from the same Config to reread the file, coalesces concurrent refreshes, and replays the individual request at most once. Explicit fixed-token/Basic/non-file configurations use the native client without this extra refresh policy.

Remain cfg(test), no public feature, no configuration discovery, no reading real kubeconfig/service-account credentials. Do not edit SDKs, Java, protocol, CLI, catalog, resource behavior or root acceptance docs. No new dependencies expected; tower/hyper/kube are already available. New `src/kubernetes_client.rs`, focused tests/support file, necessary shared HTTP fixture additions and lib.rs cfg(test) wiring only.

## Architecture and invariants

- Reuse kube Client construction and its TLS/auth/HTTP stack. Do not hand-build another transport or generic provider/client framework. A small `tower::service_fn` facade over shared generation/current-client state is acceptable. Prefer a single ClientBuilder layer only if clearly simpler; do not reconstruct kube's transport stack to save a small wrapper.
- If using Client::new around an existing Client, document the concrete cost: kube creates a bounded1024 Buffer per client, hence facade+current inner have two buffers/workers. Old inner clients survive only while outstanding requests/streams own them. No per-request task or unbounded list of clients. This is a bounded implementation tradeoff to measure later, not a footprint claim.
- One authority for current client and refresh generation. Snapshot client/generation, release lock, perform HTTP. On401, refresh only if generation still equals the request snapshot; otherwise reuse the already refreshed client. Never hold the ownership mutex across HTTP I/O. Refresh work may serialize under its own ownership guard; cancellation must not leave the guard or state stuck.
- Return the same native facade to all Api users; existing clones must observe the refreshed inner client without being recreated manually.
- Replay request method/URI/headers/body exactly, using kube Body::try_clone and standard HTTP parts. Do not collect an unbounded/nonreplayable stream just to enable retry; such a request is returned without replay. Drop/cancel the first401 response before the second send.
- Add retry only for HTTP401 and effective token-file authentication. No extra retry on403,429,5xx, transport failures, or a second401. Preserve the supplied Config/native retry policy: all focused tests explicitly set `default_retry=false` so the new adapter's behavior is isolated. Java production native retries are a separate unresolved bootstrap gate; do not silently disable them globally.
- Rebuild from the same explicit Config: keep endpoint, namespace, TLS settings, timeouts and other policies. No infer()/try_default(), no environment or home discovery. A failed rebuild is an explicit error and must not publish a half-constructed client or send another request. Error mapping and all invalid credential cases must be evaluated with source/bootstrap before public exposure.
- Do not log tokens or derive Debug output exposing credentials. Test credentials are synthetic. Effective auth precedence must match kube's actual selected authentication: token_file must not override a fixed inline token or Basic/auth-provider selection.

## Proof and limitations

Original Java evidence: tools/java-oracles/k8s-auth-refresh (eight cases, original ClientConfig, fixed-vs-reloadable tokens, one401 retry, endpoint retained, malformed kubeconfig rejected). Earlier standalone tools/client-probes/kubernetes proves native kube cached token gap and basic HTTPS trust. It does NOT prove this new shared adapter. This assignment covers explicit token-file configuration only; inline kubeconfig token reload, full bootstrap selection, exec/OIDC, periodic-refresh parity, CA policy, native management retries, and watch integration remain separate gates. Do not label all authentication complete.

## Tests and verification

Use actual local HTTP with recorded headers/requests, finite deadlines and joined fixture shutdown:

1. Warmup native file-token cache, rotate file, receive401 then one replay with the new token; another request through an Api clone created before rotation succeeds with the refreshed client.
2. Concurrent requests all capture the old generation and reach a barrier before401; verify one published refresh generation and one retry each. A narrowly test-only observer is acceptable; response counts alone do not prove coalescing.
3. Repeated401 stops after two attempts for that request.403/5xx/transport errors have no adapter-added retry with native retry disabled.
4. A POST body is identical on the401 replay; transport/5xx does not trigger an adapter replay.
5. Fixed inline token and Basic authentication do not trigger this token-file refresh; also test precedence when a lower-priority token_file is present.
6. Refresh failure leaves the current generation usable/retryable and sends no extra HTTP; then repairing the file allows a later request to refresh. Caller cancellation during pending network I/O must release ownership so another call succeeds; no leaked per-request task.
7. Preserve existing manager/deletion/environment regressions. Add a manager operation using the shared facade so tests do not exercise only a standalone helper. Watch handshake/body cancellation and TLS are subsequent explicit integration proofs, not implied by HTTP tests.

Test-first baseline before implementation, targeted suite then full isolated core/fmt/clippy locked/offline, unchanged normal core tree and262 SDK hashes. No release matrix needed for cfg(test)-only code. Record actual commands/counts and limits early in `.local/m4-shared-token-client-progress.md`. Root owns independent acceptance, commits and the next assignment.

## Acceptance

Accepted after independent root review:852 passed/1 ignored,12 focused HTTP tests, fmt/clippy clean, unchanged normal core dependencies and262 SDK hashes. See `docs/reviews/2026-12-03-kubernetes-shared-token-client.md`. Bootstrap/auth-source/TLS and management retry gates remain open.
