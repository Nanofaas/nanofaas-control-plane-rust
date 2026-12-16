# Kubeconfig selection comparison

Eleven local scenarios execute the unchanged Java `KubernetesClientConfig`
at the pinned commit in `provenance.json`, using Fabric8 8.0.0. No standins,
HTTP requests, cluster, VM or inference-host application execution. All files
and credentials are synthetic. A constant master URL override isolates context,
namespace and credential selection; this does not prove endpoint selection.

Java falls back to the service account for missing, empty or directory paths.
Whitespace and malformed YAML fail. A nonempty config without a context yields
no selected context/namespace/credential. With two valid files, the first wins;
if its selected context is missing, Java selects the second file's valid context.
Empty then valid works; malformed then valid fails.

Six native Rust parser/merge scenarios are recorded in `native-results.jsonl`.
The existing standalone client-probe workspace supplies kube 5.2.0. Native
validation rejects missing current-context and an unknown selected context;
other corresponding scenarios match. This probe does not implement bootstrap,
service-account fallback, refresh, credential plugins or the public provider.
These differences are a compatibility decision, not a demonstrated Java bug.

Both published runners were executed locally and compared byte for byte with
the recorded results. The Java runner verifies original source, driver, results
and JAR hashes. Native source, lock and result hashes are in provenance.

```bash
python3 tools/java-oracles/k8s-kubeconfig-selection/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk-25 \
  --jar-dir /path/to/fabric8-and-jackson-jars \
  --jar-dir /path/to/spring-jars \
  --output /tmp/nanofaas-kubeconfig-selection-replay
cargo run --manifest-path tools/client-probes/kubernetes/Cargo.toml \
  --bin kubeconfig_selection --locked --offline > /tmp/native-selection.jsonl
cmp tools/java-oracles/k8s-kubeconfig-selection/native-results.jsonl \
  /tmp/native-selection.jsonl
```

Unreadable files, actual in-cluster mounting, network authentication and refresh
are outside this proof. No SDK or application dependency change.
