# Kubernetes client contract probe

Standalone test workspace for `kube 5.2.0`, `kube-runtime 5.2.0` and
`k8s-openapi 0.29.0` (`v1_33` types). It does not enable a NanoFaaS module or
add dependencies to the production workspace. TLS uses `aws-lc-rs`, without
the default `ring` feature.

Requires the repository Rust toolchain, Python 3 and OpenSSL on PATH. From
the repository root, fetch the locked dependencies once, then run offline:

```bash
cargo fetch --locked --manifest-path tools/client-probes/kubernetes/Cargo.toml
python3 tools/client-probes/kubernetes/run_probe.py --build
```

On the development machine, first source `.local/toolchain-env.sh`. The
runner inherits the caller's toolchain; it does not install one. It honors
`CARGO` and `CARGO_TARGET_DIR`. The default target is `target/m4-kube-probe`;
logs and `results.json` go under its `evidence` directory. Use
`--output-dir PATH` to select another evidence directory. Without `--build`,
the runner uses the existing probe binary.

The runner creates temporary certificates and fake tokens, starts HTTPS
servers only on `127.0.0.1`, and removes its fixtures afterward. Rust uses
explicit `Config::new`, never credential discovery, exec plugins or a real
cluster. Child processes, server connections and handler threads have
bounded cleanup. No SDK or Java checkout is needed to run it.

## Twelve checks

- Trusted CA succeeds; an unrelated CA fails before any HTTP request.
- The unmodified client demonstrates the token-rotation gap: the existing
  client sends its cached token and returns 401 without refreshing it.
- A proof-only GET helper rebuilds the client and retries once on 401.
  Warm-client rotation succeeds; repeated 401, 403 and transport failure
  exercise the same helper and verify the retry boundary.
- Merge PATCH uses the expected path, content type and body.
- Scaling performs GET scale, PUT scale without resourceVersion, then GET
  Deployment, including a scale response with no `spec`.
- The watcher paginates, applies/deletes objects, relists after 410 and
  closes its held connection before the child exits. Recorded selectors,
  continuation tokens and resourceVersions are checked.
- A deliberate retained-watch negative control must fail that cancellation
  condition while the child remains alive. The runner reports this expected
  rejection as a successful negative-control check.

The drop marker is published atomically. The child waits for a parent
acknowledgment, so process exit cannot masquerade as watcher cancellation.

This verifies a fake API protocol, not Kubernetes admission, RBAC, HPA,
image pulling, rollout/readiness, real service-account rotation, or Java
informer resync parity. The GET helper is not a production authentication
adapter: shared-client ownership, concurrent refresh and the complete
provider retry policy remain to implement and verify. Type feature
`v1_33` is not a minimum-server compatibility certification.
