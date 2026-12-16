# Original Java credential-source changes on401

Four loopback HTTP scenarios execute the unchanged NanoFaaS client factory
with Fabric8 8.0.0. One original source, zero standins. Synthetic files and
credentials only; no cluster, real credentials or inference-host execution.

Each scenario first succeeds with the original credential, then changes files
and receives401 on the next request:

| Change | Observed requests | Outcome |
|---|---|---|
| Kubeconfig disappears; service-account file has new token | original, original, new | success |
| Started with service account; valid kubeconfig appears with new token while SA keeps old token | original, original, new | success |
| Kubeconfig token becomes empty | original, original |401, no replay |
| Kubeconfig becomes malformed | original, original | client error code-1, no replay |

This confirms that refresh re-evaluates sources, rather than pinning the initial
source kind. An empty newly loaded token does not replace the original header
or cause a replay. Malformed refresh fails. The factory uses its real native
interceptor, not an imitation. A constant master URL isolates credential-source
selection; endpoint retention is covered separately by `k8s-auth-refresh`.

The published runner was replayed from the pinned original source; source,
driver, result and all JAR hashes are verified using `provenance.json`.
Results SHA-256:
`bca17c7c3913cafe825827d64b4729453ef5275377433252d89feb72a21a975a`.

```bash
python3 tools/java-oracles/k8s-auth-source-refresh/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk-25 \
  --jar-dir /path/to/fabric8-and-jackson-jars \
  --jar-dir /path/to/spring-jars \
  --output /tmp/nanofaas-auth-source-refresh-replay
```

This does not prove proactive one-minute refresh, credential plugins, TLS,
context-change handling, actual in-cluster mounting or the eventual Rust
bootstrap implementation. SDKs remain unchanged.
