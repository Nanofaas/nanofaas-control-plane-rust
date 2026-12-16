# Original Java action fail-safe around401 replay

One local HTTP scenario executes the unchanged NanoFaaS Kubernetes factory
with Fabric8 8.0.0. Synthetic kubeconfig/token; one original source, zero standins.

Request timeout is explicitly10s and management retry limit1. The fixture
withholds the first401 headers for8.5s, then withholds the replay's200 headers
for another8.5s. Each individual delay is below10s, but together they exceed
the action fail-safe of15s (10s + min(10s,5s)). The operation fails with a typed
`java.util.concurrent.TimeoutException` in its cause chain, asserted by the
driver, after exactly two requests. No further management attempt is made.
Diagnostic elapsed time was about15.04s; this is not a latency benchmark.

The native token-refresh interceptor reloads the same nonempty synthetic token
on401 and performs its single replay. No interceptor or transport replacement.
All server threads and files close in finally. This establishes the outer
boundary and terminal timeout category; the separate `k8s-request-timeout`
proof covers retryable individual header timeouts and body completion.

The published runner verifies original source, driver, all JARs and canonical
results. Fresh replay passed. Results SHA-256:
`b484cc5ecf824f7c374e1226f360e814aac500a1f03382bed6ff4bcde6b5ab1b`.

```bash
python3 tools/java-oracles/k8s-action-timeout/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk-25 \
  --jar-dir /path/to/fabric8-and-jackson-jars \
  --jar-dir /path/to/spring-jars \
  --output /tmp/nanofaas-action-timeout-replay
```

Allow approximately16s for this case. No cluster/TLS/connect-timeout,
proactive-refresh, Rust implementation, footprint or SDK claim.
