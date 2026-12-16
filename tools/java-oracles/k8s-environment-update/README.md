# Original Java environment-update HTTP contract

The probe compiles 19 unchanged original source classes at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with the original Fabric8 8.0.0/JDK
transport and zjsonpatch 8.0.0. One compilation stand-in supplies only the provider
BACKEND_ID constant. Original ResourceManager.updatePodEnvironment runs against
an HTTP server bound only to loopback; no Java checkout file is changed.

Seven cases are recorded: missing Deployment; unchanged environment; changed
environment; missing env field; environment concurrently updated before edit;
PATCH500; PATCH409. Object keys in the output are canonicalized, array order is not.

Missing/unchanged cases make one GET and no PATCH. Other cases make two GETs and
one application/json-patch+json PATCH. The fixture changes replicas and the
sidecar image between the GETs; both survive. The PATCH includes an add operation
for metadata.resourceVersion from the second GET, even when the environment became
identical before edit. Failures500/409 propagate without extra requests with
client retry disabled. The fixture applies the original JsonPatch library to its
current object; it does not emulate Kubernetes admission/resourceVersion conflict
validation. The 409 is injected, not produced by a real apiserver.

```sh
python3 tools/java-oracles/k8s-environment-update/run.py \
  --java-repo "$JAVA_REPO" \
  --jdk /path/to/jdk-25 \
  --jar-dir /path/to/verified-jars \
  --output /tmp/nanofaas-env-update-replay
```

Repeat --jar-dir if necessary. The output directory must not exist. Source/JAR
hashes and Maven URLs are in provenance.json; dependencies are BOM-derived,
not a claim of full Gradle resolution. zjsonpatch uses the Fabric8 project version
8.0.0 from its parent POM. Expected canonical result SHA-256:
`9b445983c1db375752309bcc7e9cb5c85a8353cd694b2dcdb29e9e4c98b15b53`.

No provider pool, catalog, Spring HTTP route, rollout controller or real cluster
is executed. This proof prepares the Rust environment-patch implementation.
