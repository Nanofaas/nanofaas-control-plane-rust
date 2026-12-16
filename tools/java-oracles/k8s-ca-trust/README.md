# Explicit Kubernetes CA trust probe

Runs the unchanged Java KubernetesClientConfig factory at the baseline pinned
in provenance.json with Fabric8 8.0.0. No stand-ins, HTTP requests or cluster.
SSLUtils.trustManagers is inspected separately using the same CA file. This
proves client construction and trust-store contents, not a TLS handshake.

Five observations: valid CA adds a root to the default JDK roots; the loaded
trust manager keeps its snapshot after file replacement; empty, arbitrary-text
and invalid-DER PEM files all construct successfully without adding a root.
Default-root augmentation is an observed policy, not itself reported as a bug.
Silently ignoring an invalid explicitly supplied CA is the reported defect.

The public test certificate contains no private key. The runner verifies every
original source, dependency JAR, driver, certificate and expected-results hash.
Supply a JDK 25 installation and directories containing the pinned JARs:

```bash
python3 tools/java-oracles/k8s-ca-trust/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk25 \
  --jar-dir /path/to/jars --output /tmp/new-ca-probe-directory
```

Repeat `--jar-dir` if needed. The output directory must not exist. Independent
local replay on 2026-12-04 passed all five observations. Results SHA-256:
`1eb0257a439ef1000ac782cd22e78d5bce98675c15de20ce83e1e72570806bb1`.
