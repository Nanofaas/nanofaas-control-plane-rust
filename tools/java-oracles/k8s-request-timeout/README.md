# Original Java request-timeout boundary

Four local HTTP scenarios execute the unchanged NanoFaaS Kubernetes client
factory with Fabric8 8.0.0/JDK HTTP. Synthetic kubeconfig and credentials only.
The request timeout is explicitly shortened to 200 ms; retry limit is zero
except the final case, where it is one. This isolates semantics without waiting
for the production default. Each operation is a typed Deployment GET.

| Fixture | Result | Requests |
|---|---|---:|
| Immediate valid response | success | 1 |
| Headers withheld for 800 ms | failure | 1 |
| Headers and first body byte immediately; remainder after 800 ms | success | 1 |
| First headers delayed; retry answers immediately | success | 2 |

The body case proves the configured request timeout does not impose a total
body-completion deadline here. The fourth case proves a header timeout is
eligible for the configured retry policy. Elapsed times are diagnostic stderr,
not asserted performance figures. Source inspection agrees: StandardHttpClient
retries the send/header future; SendAsyncUtils.bytes waits for body completion
after it. No Rust timeout implementation, POST replay, connect/TLS timeout,
401 timing, watch timeout, real cluster or memory claim follows from this proof.

The runner verifies original source, driver, all external JARs and canonical
results against `provenance.json`. One unchanged source, zero standins.
All servers/executors close in finally; application execution is local.

```bash
python3 tools/java-oracles/k8s-request-timeout/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk-25 \
  --jar-dir /path/to/fabric8-and-jackson-jars \
  --jar-dir /path/to/spring-jars \
  --output /tmp/nanofaas-request-timeout-replay
```

Results SHA-256:
`7598c2895937edeb63f7cefbdd4e0f5c3d898e9c2bf018702f66357528628e99`.
