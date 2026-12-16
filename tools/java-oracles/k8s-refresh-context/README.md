# Original Java refresh context and unrelated TLS paths

Three local loopback scenarios execute the original NanoFaaS client factory
from the pinned baseline with Fabric8 8.0.0. The process first succeeds with
`synthetic-first`, changes only the synthetic kubeconfig, then receives 401
and succeeds with `synthetic-next` after refresh.

| Change after initial success | Observed requests |
|---|---|
| `current-context` points to another existing context whose token is wrong; original context still exists with the new token | first, first, rotated |
| Referenced cluster removed while context/user/new token remain | first, first, rotated |
| Referenced CA, client certificate and client key point to missing files | first, first, rotated |

This confirms the original selected context remains in use, and credential
refresh does not require the cluster entry or usable TLS file paths. Java may
attempt key-algorithm detection and catch an I/O failure; this probe does not
claim no file reads. The master URL is fixed by a synthetic system property.
These are HTTP tests, not evidence about a TLS handshake or retained client
certificate identity. Original-context retention across service-account
fallback, proactive timing and plugins require separate verification.

The driver contains assertions on the exact credential sequence and success.
The runner verifies original source, driver, results and all 19 JAR hashes,
compiles in a fresh directory, removes Java-option/Kubernetes/proxy environment
overrides and compares canonical output. Service-account discovery is disabled.
No cluster, real credentials, production source substitution or SDK changes.

```sh
python3 tools/java-oracles/k8s-refresh-context/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk25 \
  --jar-dir /path/to/fabric8-and-jackson-jars \
  --jar-dir /path/to/spring-jars \
  --output /tmp/new-refresh-context-replay
```

Root local execution: exit 0, three observations; results SHA-256
`69000a285fa31397b755e94767ad330456f61d82651d1715288be620cef525db`.
Dependency provenance describes a focused executable harness, not a complete
Gradle dependency resolution. Existing accepted oracle bundles are unchanged.
