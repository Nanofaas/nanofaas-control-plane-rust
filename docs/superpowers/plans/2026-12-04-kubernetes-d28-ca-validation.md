# D28 Kubernetes CA validation implementation plan

Approved by the user on 2026-12-04. DeepSeek implements at xhigh; Codex reviews
and verifies independently. Spec: ../specs/2026-12-01-rust-port-design.md.
Decision and original proof: ../../reviews/2026-12-04-kubernetes-ca-trust.md.

**Goal:** Reject empty or malformed supplied CA bundles during bootstrap and
retain the native explicit-bundle-only trust policy, with static trust roots.
**Architecture:** Validate the existing Config.root_cert for both bootstrap
branches using existing rustls facilities. No custom ASN.1/PEM parser, manifest
changes, new TLS client, periodic reload or system-root merging.

## Implementation and tests

- [ ] In kubernetes_bootstrap.rs add one shared validation step for a supplied
  root bundle: Some(empty) is invalid; every certificate must parse as a trust
  anchor. Use existing tokio_rustls::rustls::RootCertStore::add, not the lenient
  add_parsable_certificates that silently skips failures. PEM base64 decoding
  alone is insufficient. None retains native platform verification.
- [ ] Apply it after native kubeconfig conversion and after SA PEM loading.
  Preserve typed errors without credential bytes. Do not duplicate source
  selection or manually parse YAML. Keep root_cert_file unset.
- [ ] Write failing tests first for invalid DER PEM and mixed valid/invalid DER
  in both orders; test SA file, kubeconfig relative CA path and inline CA data.
  Include empty, arbitrary-text and malformed-PEM inputs, and a valid control.
  All invalid cases must fail on load, including an HTTP endpoint where no TLS
  handshake would otherwise expose the error. Preserve PEM comments/whitespace.
- [ ] Strengthen the existing malformed-kubeconfig test: loading must fail,
  not merely a later TLS handshake. Keep trusted/untrusted loopback TLS and
  static CA snapshot checks. Verify absence of configured CA leaves None,
  whereas an explicit bundle contains only its supplied roots.
- [ ] Update module comments to the approved decision and remove pending-policy
  wording. Keep broader bootstrap/source-refresh/public-provider limitations.
- [ ] Run focused bootstrap and Kubernetes tests, fmt and clippy locked/offline;
  freeze source and report exact outcomes in .local/m4-d28-ca-progress.md.
  Root performs the full core/hash/normal-dependency/SDK checks afterward.

All tests local with synthetic material. Java and SDKs unchanged. This task
does not implement token refresh, mutual TLS rotation, environment discovery,
the public provider or additional certificate policy beyond D28.

Root parser review: native kube certs uses pem::parse_many, whose capture
iterator may omit an incomplete trailing PEM block. Add valid-plus-truncated
CERTIFICATE and reverse-order regressions, plus invalid base64, for file/inline
and SA inputs. If native conversion loses malformed input, validate the selected
raw CA bytes with existing strict CertificateDer/PemObject parsing before that
information is lost. Preserve native data-over-file precedence and relative
paths. Do not write a PEM parser or accept dropped malformed certificates.
