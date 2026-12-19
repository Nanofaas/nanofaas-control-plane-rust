# Original Java Kubernetes partial-deletion reproduction

Pinned Java: `8a681ff4a83badd28f8350f68f227737e8cb5ce8`.
Compiles 19 unchanged original classes with the exact JAR hashes in
`provenance.json`. One compile fixture supplies only the provider's `k8s`
constant; it supplies no lifecycle behavior.

The original `KubernetesResourceManager` uses Fabric8 8.0.0 and its JDK HTTP
client against a loopback HTTP server. DELETE HPA succeeds; DELETE Service
returns 500 without deleting it. Deployment deletion is never requested.
The observed exception is ordinary `KubernetesClientException`, not
`PartialDeprovisionException`.

This reproduces [Java issue #298](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/298).
The consequence in `FunctionService.rollbackRemoval` is traced from source;
FunctionService, Spring and a real cluster are not executed here.

Example from the development checkout (JDK 25; JAR directories must contain
the exact files listed in `provenance.json`):

```bash
python3 tools/java-oracles/k8s-partial-deprovision/run.py \
  --java-repo "$JAVA_REPO" \
  --jdk ../.toolchains/temurin-25.0.5.1+2/jdk-25.0.5.1+2 \
  --jar-dir .local/m4-k8s-builder-oracle/deps \
  --jar-dir .local/m4-k8s-deprovision-oracle/deps \
  --jar-dir .local/java-probes \
  --output /tmp/nanofaas-k8s-deprovision-replay
```

The output directory must not exist. Source extraction and compilation use
explicit file lists and `javac -sourcepath ''`; the Java checkout is not
modified. JARs and extracted Java files are not included in this bundle.
The runner checks byte-identical output. A successful replay means the
defect was reproduced, not that deletion behaved correctly.
