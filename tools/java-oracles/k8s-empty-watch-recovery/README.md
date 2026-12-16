# Original Java EndpointSlice watch recovery

Three local HTTP scenarios execute the unchanged NanoFaaS
`KubernetesClientConfig` and `EndpointSliceWatcher` at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`, with pinned Fabric88.0.0/JDK HTTP
and the real informer/store. No source replacements or mocks of the informer.
A synthetic kubeconfig points only to the loopback fixture.

| First HTTP watch | Lists | HTTP watches | Second watch version | Observed backend |
|---|---:|---:|---|---|
| Immediately closes, no messages | 2 | 2 | 2 |10.0.0.2:8080 |
| Closes without messages after2.2 seconds | 1 | 2 | 1 |10.0.0.1:8080 |
| In-band ERROR403 then closes | 1 | 2 | 1 |10.0.0.1:8080 |

The fixture's list response changes the address and resourceVersion on each
list. It verifies the version in the second HTTP watch request and the
original observer's eventual backend view. Thus the fast case proves a relist
and updated store, not merely a second connection. The slow and ERROR controls
prove that normal reconnect does not always relist.

The fixture deliberately answers WebSocket upgrades with HTTP200, causing
Fabric8's supported HTTP fallback. Fast recovery makes two such fallbacks;
ordinary HTTP reconnect reuses its manager and makes one. This proves HTTP
fallback behavior, not WebSocket-frame recovery, a real cluster, GKE behavior,
TLS, permissions, throughput or exact reconnect timing. The2.2-second wait is
a boundary control, not a latency benchmark. The held second HTTP watch is
closed by the original observer before the fixture task is joined.

Source explanation: Fabric8 `AbstractWatchManager.watchEnded` treats a
zero-message clean close with a resourceVersion and age below two seconds as
stale and reports410. Its ordinary reconnect path and in-band ERROR recovery
preserve the current version. This is expected Java behavior, not a Java bug.

Fresh published replay:3 scenarios passed,2 original sources,0 replacements.
Results SHA-256:
`640941d415772b0cd4e349028c3235d26b00106b7aeea9e7b4cc4f1b511e9e2d`.
The runner verifies source, driver, results and every external JAR hash in
`provenance.json`. Requires Git, Python3, JDK25 and the recorded cached JARs.
All application execution is local; no VM or inference-host test.

```bash
python3 tools/java-oracles/k8s-empty-watch-recovery/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk-25 \
  --jar-dir /path/to/fabric8-and-jackson-jars \
  --jar-dir /path/to/spring-jars \
  --output /tmp/nanofaas-watch-recovery-replay
```
