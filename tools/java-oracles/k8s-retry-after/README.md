# Original Fabric8 Retry-After regression

Three independent runs of the original NanoFaaS KubernetesClientConfig factory and Fabric8/JdkHTTP8.0.0. A Deployment CREATE receives HTTP429 with `Retry-After: 5`; the next POST succeeds. Each second POST is observed less than2 seconds after the first request, violating the requested5-second delay. Initial observed gaps:154,105,104ms. These are diagnostic wall-clock observations, not a performance benchmark.

The fixture asserts the wide separation (<2s versus5s), records deterministic categorical observations in results.jsonl and writes actual timing to runtime.log. Under excessive host scheduling delay the reproduction can fail rather than claim success. Backoff defaults are unchanged:10 retries and100ms initial delay. It does not test HTTP-date parsing, request cancellation, all status codes, real Kubernetes side effects or retry exhaustion.

One original Java source, verified Fabric8 binaries, no standins or production edits; synthetic credentials and loopback only. The cause is source-traced to Fabric8 AsyncUtils.retryWithExponentialBackoff: it calls shouldRetry, stores retryValue, checks that value is nonnegative, but schedules using the original retryInterval. StandardHttpClient computes the larger Retry-After value, which is discarded at scheduling.

Run run.py with the --java-repo/--jdk/repeated --jar-dir parameters from ../k8s-auth-refresh/README.md and a fresh --output directory. All source/driver/JAR/result hashes are verified. No changes to Rust retries or SDKs are made by this probe.
