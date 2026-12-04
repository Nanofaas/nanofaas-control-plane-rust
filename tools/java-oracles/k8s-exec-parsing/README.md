# Original ExecCredential parsing probe

Nine local observations invoke original Fabric8 8.0.0
`Serialization.unmarshal(..., Config.ExecCredential.class)`. This isolates the
parser used by exec; it does not execute a command or perform HTTP/TLS.
Uses the exact 17 hash-pinned JARs and sanitized Java environment defined by
the sibling `k8s-exec-outcomes` oracle. No modified application source, real
credential or `.local` dependency. Synthetic inputs and expected observations
are versioned in `cases.json`; runner asserts every output.

```sh
python3 tools/java-oracles/k8s-exec-parsing/run.py \
  --jdk /path/to/jdk25 --jar-dir /path/to/pinned-jars \
  --output /tmp/new-exec-parsing-replay
```

Multiple `--jar-dir` arguments are accepted. Root reproduced all nine cases:
numeric/boolean string fields are coerced; object token/kind fields fail;
expirationTimestamp is ignored even when an object; trailing text after a
complete JSON credential is accepted. These are compatibility observations,
not newly reported bugs. A Rust implementation must check actual parser
behavior rather than assume that serde string fields reproduce Jackson.

Scope does not include every YAML scalar representation, number magnitude,
encoding, multiple documents, duplicate keys, command process or auth selection.
Passing these cases is not evidence of full parser equivalence. General YAML
and initial/refresh auth outcomes are covered separately by the sibling oracle.
