# Original Kubernetes management POST retry probe

Three loopback observations invoke the original NanoFaaS KubernetesClientConfig factory and Fabric8/JdkHTTP8.0.0. A Deployment CREATE receives one500, one429, or a connection close after the fixture read the full request; the next attempt succeeds. In each case the fixture records two identical POST requests. This proves retries of Kubernetes management POSTs, not function-invocation dispatch retries.

The original factory reports default backoffLimit10 and interval100ms. These values are read, not exhausted by this probe. It does not measure total request deadlines, retry exhaustion, Retry-After/date handling, TLS classification, or whether the first write was committed by a real apiserver. The close case observes replay, not attribution of every internal JDK/Fabric8 retry step.

All credentials and kubeconfig are synthetic; server is loopback, no real cluster. No Java production edits, standins, Spring application context or Rust dependency changes. One unchanged Java source is extracted and hashed. The fixed focused JAR set matches the auth-refresh oracle; it is not a full Gradle dependency resolution.

Run `run.py` with the --java-repo, --jdk and repeated --jar-dir parameters described in ../k8s-auth-refresh/README.md, plus a fresh --output directory. Driver, original source, JAR and canonical result hashes are verified before replay.
