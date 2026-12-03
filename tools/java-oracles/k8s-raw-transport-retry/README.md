# Original Java retries after malformed HTTP and TCP reset

Two local socket scenarios use the original NanoFaaS KubernetesClientConfig factory and pinned Fabric8/JdkHTTP8.0.0. After receiving the complete Deployment POST, the server first sends an invalid HTTP status line or closes with SO_LINGER(0), then accepts a second connection and returns201. Both scenarios assert exactly two identical POST request lines and bodies and successful completion.

This demonstrates the original client outcome, without attributing every internal retry step exclusively to Fabric8 or JDK. It does not prove all transport failures, malformed body behavior, timeout equivalence or real Kubernetes side effects. The peer is loopback-only, bounded to two connections, with finite read/accept/join timeouts and synthetic kubeconfig credentials. One unchanged original source and verified dependency binaries; no standins or Java repository edits.

Run `run.py` with the same --java-repo/--jdk/repeated --jar-dir parameters as `../k8s-management-retry/README.md` and a fresh --output directory. The harness verifies source, driver, JAR and result hashes and clears Kubernetes environment overrides. Fresh replay results SHA256: `ffb88cd73c89fea7495fa21936c495124b2abc728e818a4f46aac25d8e4eabbf`.
