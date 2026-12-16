# Original Java Kubernetes authentication refresh probe

Eight local HTTP observations using original Fabric88.0.0/JdkHTTP binaries. Six cases invoke the original NanoFaaS `KubernetesClientConfig.kubernetesClient()` source from8a681ff4; static-token and Basic-auth cases construct explicit Fabric8 Config values to isolate interceptor policy. No production source substitutions, no Spring application context, no Rust runtime, no real cluster.

Every request targets an ephemeral loopback server and uses synthetic credentials. The process points kubeconfig and service-account token/namespace at temporary files, strips Kubernetes environment overrides, and restores JVM properties after each case. Output records credential labels only. The endpoint-change case rewrites the kubeconfig endpoint to an unreachable loopback port and verifies that the refreshed token is still used at the original server.

Observed contracts:

- Kubeconfig inline-token and service-account token rotation: warmup first token, stale token rejected401, fresh token retried once.
- A changed kubeconfig endpoint does not redirect an existing client during token refresh.
- A second401 is propagated;403 is not retried.
- Explicit static-token and Basic-auth rejection are not retried.
- Existing malformed kubeconfig raises a parser error before any HTTP request, despite a synthetic service-account token being available.

This does not prove concurrent refresh coalescing, TLS/CA rotation, exec/OIDC authentication, periodic token refresh timing, POST replay, or watch reconnection. HTTPS CA trust and simple token rotation have separate Rust client-probe evidence. Credential source and endpoint behavior here are original Java evidence for the next implementation assignment.

Run with JDK25, the pinned Java checkout and JAR directories containing the hashes in provenance.json:

```sh
python3 tools/java-oracles/k8s-auth-refresh/run.py \
  --java-repo "$JAVA_REPO" \
  --jdk /path/to/jdk25 \
  --jar-dir /path/to/fabric8-and-jackson-jars \
  --jar-dir /path/to/spring-jars \
  --output /tmp/new-auth-replay
```

The runner extracts and verifies the one original source, compiles into a fresh output directory, verifies every JAR/driver/result hash and compares canonical JSON observations. Multiple --jar-dir arguments are accepted. Dependency provenance describes a focused executable harness, not a complete Gradle dependency resolution. Jackson YAML3.1.8 matches the existing harness Jackson version; its POM and download hashes are recorded in downloads.json. No Cargo dependencies are added.
