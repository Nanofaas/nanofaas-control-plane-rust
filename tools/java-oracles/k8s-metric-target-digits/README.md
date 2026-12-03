# JDK decimal digits used by HPA targets

This standalone JDK 25 probe enumerates `Character.digit(char, 10)` over all
65,536 UTF-16 code units, verifies that its decimal digits form 37 contiguous
ranges of ten characters, and records representative `Integer.parseInt` results.
It uses the fallback 50 found in the original Java KubernetesMetricsTranslator.
It does not execute that translator, Fabric8, an HTTP API or a cluster.

Run locally with the same JDK as the other Java oracles:

```sh
/path/to/jdk-25/bin/java tools/java-oracles/k8s-metric-target-digits/MetricTargetDigitsProbe.java > /tmp/metric-target-digits.json
cmp tools/java-oracles/k8s-metric-target-digits/results.json /tmp/metric-target-digits.json
```

The Rust regression cases use these observed ranges. Supplementary mathematical
digits are rejected because `Integer.parseInt` operates on UTF-16 characters;
signed ASCII, Arabic-Indic and fullwidth decimal digits are supported. Whitespace,
hex notation and integer overflow trigger the default. The digit table is tied to
JDK 25 and must be rechecked when updating the Java reference runtime.
