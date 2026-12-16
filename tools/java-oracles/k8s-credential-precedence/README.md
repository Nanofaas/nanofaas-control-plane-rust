# Fabric8 credential-precedence probe

Five local HTTP observations using the original NanoFaaS
`KubernetesClientConfig.kubernetesClient()` factory and pinned Fabric8 8.0.0 /
JdkHTTP binaries. The Java repository is read-only; existing accepted oracle
fixtures and results are unchanged.

Every case uses a synthetic kubeconfig, a synthetic loopback HTTP server, and
synthetic credential labels. The exec case runs only a local synthetic
`/bin/sh` script that prints a fixed `ExecCredential` JSON. No real cluster,
credential, or plugin is used.

## Observed contracts

| kubeconfig user | presented Authorization |
|---|---|
| inline token only | `Bearer synthetic-inline` |
| `tokenFile` only | none |
| inline token + auth-provider access-token | `Bearer synthetic-inline` |
| inline token + deterministic exec token | `Bearer synthetic-exec` |
| Basic + auth-provider access-token | `Basic c3ludGhldGljLXVzZXI6c3ludGhldGljLXBhc3M=` (`synthetic-user:synthetic-pass`) |

These show Fabric8 ignores kubeconfig `tokenFile`, a nonempty inline token
suppresses auth-provider, exec can replace a nonempty inline token, and Basic
wins over auth-provider. Native kube precedence is different; do not treat
these as a permanent scope exclusion or an approved behavior choice.

## Run

```sh
python3 tools/java-oracles/k8s-credential-precedence/run.py \
  --java-repo "$JAVA_REPO" \
  --jdk /path/to/jdk25 \
  --jar-dir /path/to/fabric8-and-jackson-jars \
  --jar-dir /path/to/spring-jars \
  --output /tmp/new-credential-precedence
```

The runner verifies the driver, bundled results, original source hash, and every
JAR hash before compiling into a fresh output directory. It compares canonical
JSON observations and fails on any difference. Dependency provenance is in
`provenance.json`; this is a focused executable harness, not a complete Gradle
dependency resolution.
