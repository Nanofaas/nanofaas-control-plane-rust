# Original Fabric8 proactive refresh

Six deterministic local observations invoke the original Fabric8 8.0.0
TokenRefreshInterceptor and JdkHTTP request builder. The constructor's public
initial-timestamp argument is 30 seconds or 61 seconds before the call; no
clock replacement, real one-minute wait, network request, remote plugin or
production implementation substitute is used.

| Case | Built Authorization headers / result |
|---|---|
| Age 30 s, file rotated | original token |
| Age 61 s, file rotated; file changed again immediately after success | rotated, rotated: success resets timestamp |
| Age 61 s, empty replacement; valid token appears immediately after | original, rotated: empty replacement does not reset timestamp |
| Age 61 s, malformed kubeconfig | ParserException during before; no completed request build |
| Explicit static token, age 61 s | explicit token |
| Basic credentials, age 61 s, malformed replacement file | Basic; no reload |

Every row asserts the exact headers and expected success/failure, with zero
remote-refresh callback invocations. The initial capture predicted a wrapped
KubernetesClientException for the malformed case; the actual direct interceptor
throws SnakeYAML ParserException. The published expected class is the observed
native result, subsequently replayed. The HTTP-client facade may wrap that
exception at a different boundary.

This probe isolates the native interceptor: it does not execute the NanoFaaS
factory or send HTTP. Provenance therefore declares zero original application
sources and pins the 16 original dependency JARs actually supplied. It does not
establish nanosecond equality at 60 seconds; the strict `isBefore` comparison
was inspected in the original TokenRefreshInterceptor.isTimeToRefresh. It also
does not prove OIDC/exec, concurrent refresh or eventual Rust timer behavior.

```sh
python3 tools/java-oracles/k8s-proactive-refresh/run.py \
  --jdk /path/to/jdk25 \
  --jar-dir /path/to/fabric8-and-jackson-jars \
  --output /tmp/new-proactive-replay
```

Multiple JAR directories are accepted. The runner verifies driver/results/JAR
hashes, compiles into a fresh output directory and compares canonical JSON.
Kubernetes, Java-option and proxy overrides are removed from its environment.
Root replay also succeeded with synthetic interfering Java/proxy variables.
No `.local` path or Java checkout is required by this command.

Final root replay: exit 0, six observations. Results SHA-256:
`479003fc9dc6518b8231447e8e1a64012a5f47e4d3de0bd7407fc61819071bf4`.
