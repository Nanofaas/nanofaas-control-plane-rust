# Original Fabric8 exec parsing and refresh

Five local observations invoke original Fabric8 8.0.0 Config.fromKubeconfig and
Config.refresh on an explicit file. A synthetic shell command emits fixed JSON
and increments its temporary invocation counter. No NanoFaaS factory, HTTP send,
TLS handshake, real credential or external authentication service is involved.

| Exec output | Initial parse / explicit refresh |
|---|---|
| Token without expiration | Token selected; one execution each |
| Token expired in 2000 | Token selected; one execution each |
| Token with malformed expiration string | Token selected; one execution each |
| Token plus certificate/key | Token selected, certificate ignored; one execution each |
| Valid token JSON, process exit 7 | Token selected; one execution each |

The probe asserts one execution after construction and two after the explicit
refresh, the exact synthetic token, and absence of selected certificate data.
All five predictions were confirmed in the first execution against original
binaries, then replayed by the versioned runner. Nonzero process exit may produce
native log output; the runner captures it separately from canonical JSON.

```sh
python3 tools/java-oracles/k8s-exec-refresh/run.py \
  --jdk /path/to/jdk25 \
  --jar-dir /path/to/pinned-jars \
  --output /tmp/new-exec-refresh-replay
```

Multiple JAR directories are accepted. Include the official Maven artifact
`org.slf4j:slf4j-simple:2.0.20` in one directory (archive SHA-256
`8e701404786a4f87219d39d4853c86dfe4e86ae99376a39749df6c08e75022e0`).
This logging binding is a harness dependency, not a product dependency.
The runner verifies driver/results/JAR
hashes, compiles in a fresh directory, sanitizes Kubernetes/Java-option/proxy
environment overrides and compares canonical JSON. It uses no .local files.
Provenance records zero original application sources and the 17 supplied JARs;
this is not a claim that every class in those JARs was loaded or exercised.

Root result SHA-256:
`a8f056cf2e90fd79e50cf87f6e9975b24ae6e62ad5bbfaa716c03837c1947175`.

Together with tools/kubernetes-native-auth-probe, these observations rule out
assuming identical exec behavior from native Rust auth-layer capture: expired
tokens can run twice there, and certificate output is not exposed as a header.
Original source additionally shows a different token/certificate precedence.
These credential-selection differences alone do not establish Java bugs. A
future executor must preserve the evidenced contract or justify a demonstrated
defect before changing it.

## Confirmed credential exposure through logging

The nonzero-exit case exposes the entire synthetic ExecCredential JSON at WARN,
including `status.token`, twice: initial parsing and explicit refresh. Original
KubeConfigUtils logs the merged process output on a nonzero exit, then still
parses and accepts its valid token. The other cases exit successfully. With the
official SLF4J Simple binding, the runner asserts exactly two credential-bearing
warnings and saves stderr separately. Authentication code remains the original
Fabric8 binary. This is a demonstrated logging defect, distinct from exec
selection/expiry differences. All reproduced credentials are synthetic.
Tracked as [NanoFaaS #303](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/303) and
D29 in the Rust port's review/decision record.

Rust must not log raw exec stdout/stderr or unredacted credential objects, even
when preserving Java's acceptance of valid output after a nonzero exit. The
future exec integration must include a negative assertion on captured logs.

Unverified: initial NanoFaaS factory wiring for these five cases, timed or 401
refresh integration, valid certificate-only mTLS, environment/working-directory
and command-path behavior, cancellation, output limits, OIDC/auth-provider,
malformed JSON/apiVersion and cross-platform shell execution. The explicit-file
refresh path here must not be confused with auto-configured source selection.
