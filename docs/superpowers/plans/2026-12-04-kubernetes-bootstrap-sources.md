# Kubernetes bootstrap source selection implementation plan

Queued after private provider and D25/D27 acceptance. DeepSeek implements at
xhigh; Codex reviews and independently verifies. All application tests local,
SDK and Java immutable. Spec: `../specs/2026-12-01-rust-port-design.md`.

**Goal:** Build an explicit native kube Config from source files with approved
D26 context validation, preserving the evidenced kubeconfig/service-account
selection. This remains private until complete credential-refresh/lifecycle
integration is accepted.
**Architecture:** Reuse native Kubeconfig::read_from, merge and
Config::from_custom_kubeconfig. One concrete input struct containing resolved
source paths and host/port options is sufficient; no discovery framework,
provider SPI, custom YAML/PEM parser, credential cache or dependency.

## Evidence and contracts

Original Java factory is KubernetesClientConfig at8a681ff4. Source Config
findKubeConfigFiles/autoConfigure/tryServiceAccount and existing published
k8s-kubeconfig-selection (11 Java/6 native), k8s-auth-refresh (8 cases), and
k8s-auth-source-refresh (4 cases) establish boundaries. D26 was approved on
2026-12-04. Never infer success from Config::infer: it falls back on parse errors.

- Filter candidate kubeconfig paths in given order: missing/nonregular,
  unreadable and byte-empty files do not select a kubeconfig. Whitespace-only
  is nonempty and must fail, as must malformed selected input. No silent
  service-account fallback after selected-config validation failure.
- Native read_from must preserve paths relative to each originating file.
  Merge first-file precedence. D26 rejects missing/nonexistent selected context,
  including first invalid selection followed by a later otherwise valid one.
  D26 authorizes only those context-selection differences; do not silently
  broaden it to other Java/native differences (missing cluster/user, overrides).
  Report concrete additional mismatches with evidence before changing behavior.
- If no selected file remains, use the supplied service-account file paths.
  Existing readable token and CA are used; absent SA files do not by themselves
  prevent building the Java default endpoint https://kubernetes.default.svc/.
  Both supplied service host/port override this fallback URL. Preserve IPv6
  host joining using existing URI utilities; do not concatenate unbracketed IPv6.
- No insecure trust-all default. Load the selected CA bundle once using the existing rustls-pki-types PEM
  reader and kube Config.root_cert; malformed supplied CA must fail before any
  request. Keep root_cert_file unset: kube5.2 ReloadingVerifier silently reloads
  trust roots every60s, whereas original Fabric8 HttpClientUtils.createHttpClient
  obtains SSLUtils.trustManagers once. Token refresh must not change TLS roots. Keep native
  kubeconfig certificate/key/token/basic/exec/auth-provider data intact; do not
  claim auth-provider refresh modes are implemented by this source loader.
- Client context namespace is distinct from provider resource namespace.
  Original provider uses non-Java-blank nanofaas.k8s.namespace, else nonblank
  POD_NAMESPACE, else default. Return the raw nonblank supplied value, no trim.
- Keep full client policy mapping and file-source credential refresh out of this
  isolated loader: SharedTokenClient already owns request/retry/401 mechanics.
  Do not invent a second client-generation owner. A later source-refresh task
  reuses this loader and preserves original endpoint on credential reload.

## Files and test cycle

Create `crates/control-plane/src/kubernetes_bootstrap.rs` and focused tests in
`crates/control-plane/tests/support/kubernetes_bootstrap.rs`, cfg(test) wiring
only in lib.rs. Inputs are explicit synthetic paths/options, so tests never
read real home or cluster secrets or mutate process-wide environment. Environment
capture/public configuration mapping stays a subsequent integration task.

- [ ] Define the minimal source input and asynchronous load API returning kube
  Config; use typed errors that distinguish selected-kubeconfig failure from
  transport/client construction. Do not retain token bytes in debug reports.
- [ ] Write failing tests for the 11 selection scenarios under D26 expectations,
  first-file merge, empty-first/valid-second, absent files and default endpoint.
- [ ] Implement using native parsing/merge and existing file/cert facilities.
- [ ] Verify relative token/CA paths, host/port including IPv6, native context
  namespace and independently resolved provider namespace (blank/raw controls).
- [ ] Drive actual local HTTP/HTTPS through SharedTokenClient::for_management
  from the loaded Config: synthetic token reaches server; trusted CA succeeds;
  untrusted/malformed CA fails; selected invalid config makes zero HTTP calls.
  Use existing local fixtures/cert generation; no cluster or external network.
- [ ] Run focused bootstrap and Kubernetes regressions, fmt/clippy locked/offline;
  freeze source and report exact outcomes in .local/m4-bootstrap-sources-progress.md.
  Root runs complete core/hash/dependency/SDK checks before acceptance.

## Explicit remaining gates

Environment/property precedence beyond explicit source inputs, proactive token
refresh, source re-evaluation on401 (including inline kubeconfig token), retained
endpoint identity, optional auth-provider features, public provider/catalog/D23,
generation-fenced dispatch and provider footprint are not claimed complete.

Root source-review correction2026-12-04: the initial suggestion to reuse
root_cert_file would enable unsolicited native CA reload. Use static root_cert
with existing public CertificateDer/PemObject parsing instead; no new dependency
or custom parser. Only the static snapshot preserves Java behavior. Root replay subsequently found a separate trust-policy difference and invalid-CA handling defect; D28 is pending, see ../../reviews/2026-12-04-kubernetes-ca-trust.md. Do not accept the draft CA policy before that decision.
