# Original Java Kubernetes resource builders

59 observations from 15 unchanged Java classes at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`, using actual Fabric8 8.0.0 models
and `KubernetesSerialization`. No stand-ins or Rust-generated expectations.

Covers Deployment/Service/HPA construction, environment filtering and order,
handler timeout, runtime settings, exact decimal CPU quantities, metrics, and
headless detection. Raw invalid model inputs are labelled; two CPU precision
cases intentionally produce `ArithmeticException`. Two additional raw JSON
binding cases use Fabric8's mapper and yield `LinkedHashMap` in input order.
This does not test Spring HTTP binding, validation, provider lifecycle, a
Kubernetes API, or a real cluster.

`envEntries` preserves input map order explicitly. JSON object keys are sorted
for deterministic comparison; arrays are never sorted. CPU inputs use exact
BigDecimal strings. Consumers must reconstruct env from ordered entries, not
from the canonicalized `env` object. Binding cases retain the exact raw JSON.

## Replay

Requires Python 3, JDK 25, the Java checkout containing the pinned commit, and
13 binary JARs from the Maven coordinates/URLs in `provenance.json`.
Every source, driver and JAR hash is checked. No downloads occur in the runner.
The classpath follows the Java Spring Boot BOM overrides; it is not evidence
of a complete Gradle dependency resolution. JARs are not committed here.

```bash
python3 tools/java-oracles/k8s-resource-builders/run.py \
  --java-repo /path/to/nanofaas \
  --jdk /path/to/jdk25 \
  --deps /path/to/fabric8-and-jackson-jars \
  --spring-boot-jar /path/to/spring-boot-4.2.0.jar \
  --spring-core-jar /path/to/spring-core-7.1.0.jar \
  --jakarta-validation-jar /path/to/jakarta.validation-api-3.1.1.jar \
  --output /tmp/new-builder-replay \
  --expected tools/java-oracles/k8s-resource-builders/results.jsonl
```

Output must not exist. Explicit binary classpath and `javac -sourcepath ''`
prevent implicit source compilation. Compilation and execution have finite
timeouts. The runner also verifies explicit input environment order.

Accepted result: 59 rows, both Java commands exit 0, SHA-256
`40825fb051fe7ffcb9f598c38ea0d3c55dada410285bb6d6fe9fd497fd287e19`.
The JSONL fixture is committed; the larger JSON report is generated on replay.

## Supplemental nullable imagePullSecrets binding probe

`ImagePullBindingProbe.java` uses the same original FunctionSpec classes and
Fabric8 KubernetesSerialization to deserialize four inputs: absent list, null
list, empty list, and a mixed list with null elements. Expected stdout is
`image-pull-binding-results.txt`. This is a mapper observation, not a full Spring
HTTP or validation test; the original builder fixture independently verifies
that null elements are omitted from the resulting Pod references.

After replaying the oracle above, set `builder_classpath` to the replay output's
`classes` directory followed by the same verified binary JAR paths from
`provenance.json` (colon-separated), and run with JDK 25:

```sh
/path/to/jdk-25/bin/java -cp "$builder_classpath" tools/java-oracles/k8s-resource-builders/ImagePullBindingProbe.java > /tmp/image-pull-binding-results.txt
cmp tools/java-oracles/k8s-resource-builders/image-pull-binding-results.txt /tmp/image-pull-binding-results.txt
```

The original 59-row fixture and its provenance remain unchanged.
