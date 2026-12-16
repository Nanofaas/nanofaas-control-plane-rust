# Original registry reload after partial removal

This local probe compiles 23 unchanged original Java classes at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with seven hash-verified binary JARs.
It uses the original FunctionRegistry, FunctionApplicationState and FunctionCatalog
(including real file write/fsync/atomic replacement). The driver creates a managed
record, detaches it, marks partial removal, persists, then loads the same file into
a fresh registry instance.

One explicit substitute is used: a dynamic Validator proxy returns no violations
for `validate`; other calls fail. Bean validation is outside this probe's scope.
No original class is rewritten. No provider, FunctionService, FunctionCatalogRestorer,
Spring application, HTTP API or real cluster is executed. A fresh registry instance
is not a full process restart or successful startup reconciliation proof.

Observed result:

- Before reload, `requireAvailable` throws FunctionRemovalPendingException.
- Persisting the pending record leaves the catalog bytes unchanged.
- The new registry retains the one recovery record and backend `k8s`, but has no
  unavailable marker. The managed function is hidden from the public registry view.

This confirms that the recovery record is durable and the removal marker is
volatile. It does not imply the function is available immediately after restart:
managed records must still pass the separate startup reconciliation path.

```sh
python3 tools/java-oracles/registry-pending-removal/run.py \
  --java-repo "$JAVA_REPO" \
  --jdk /path/to/jdk-25 \
  --jar-dir /path/to/verified-jackson-jars \
  --jar-dir /path/to/verified-spring-and-validation-jars \
  --output /tmp/nanofaas-pending-removal-replay
```

The output path must not exist. Source and JAR hashes and Maven URLs are recorded in
`provenance.json`. The runner compares fresh output with `results.json`; expected
SHA-256 is `4ec1c4be552b494a3f1d98cb965a3608bf4c8c2276cc8370989974295a51990e`.
