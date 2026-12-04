# Original OIDC refresh resolver

Three synthetic cases execute original Fabric8 8.0.0
`OpenIDConnectionUtils.resolveOIDCTokenFromAuthConfig` with its JDK HTTP client
and a loopback HTTP issuer. Root reproduced the outcomes twice. The runner pins
all 16 original JAR hashes through the sibling `k8s-proactive-refresh` provenance
and uses the sanitized environment from `k8s-exec-outcomes`. No modified original
code, real credentials or `.local` prerequisite.

```sh
python3 tools/java-oracles/k8s-oidc-refresh/run.py \
  --jdk /path/to/jdk25 --jar-dir /path/to/pinned-jars \
  --output /tmp/new-oidc-refresh-replay
```

Multiple JAR directories are accepted. Requires permission to bind a local
loopback port, but no external service. Runner asserts all three exact outputs.

| Case | Original outcome |
|---|---|
| Missing provider and fallback CA, refresh token present | NullPointerException in Base64.Decoder.decode; zero HTTP requests |
| Explicit empty CA string, refresh token present | discovery GET and token POST; new id/refresh tokens returned/persisted in memory |
| No refresh token, no CA | original token returned; zero HTTP requests |

The successful control asserts Basic client authorization and refresh form
fields. Explicit empty CA is a diagnostic control, not the desired Rust trust
policy. Absence of CA must not be conflated with a supplied invalid bundle.

This establishes resolver execution and local HTTP exchange, not TLS trust,
on-disk persistence, full NanoFaaS wiring, JWT verification, all failure responses
or remote issuer behavior. The fixture never writes a kubeconfig file.
