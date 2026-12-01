# Optional Java differential oracles

These tools generate test expectations from the pinned Java dependency versions.
They are not part of the Rust build or a runtime dependency. SDKs remain unchanged.

`CharsetCorpus.java` calls the actual Netty `ByteBuf.toString(Charset)` decoder.
It emits 4,503 deterministic cases for the seven D12 charsets: every individual
byte, all bytes in sequence, BOM/malformed Unicode boundaries, 512 fixed-seed
random sequences per Unicode charset and targeted UTF-8 surrogate-prefix cases.
The aliases are obtained from the JDK rather than guessed from web labels.

Use the JDK and two official Maven JARs identified by `charset-provenance.json`.
Put `netty-buffer-4.2.20.Final.jar` and `netty-common-4.2.20.Final.jar` in a temporary
directory (`/tmp/nanofaas-charset-oracle` in this example), then from the repo root:

```sh
javac -d /tmp/nanofaas-charset-oracle -cp '/tmp/nanofaas-charset-oracle/*' tools/java-oracles/CharsetCorpus.java
java -Xmx64m -cp '/tmp/nanofaas-charset-oracle/*:/tmp/nanofaas-charset-oracle' CharsetCorpus > /tmp/nanofaas-charset-oracle/text-charsets.json
cmp tests/contracts/text-charsets.json /tmp/nanofaas-charset-oracle/text-charsets.json
```

This is decoder-level evidence, not execution of the full Java control plane.
No claim of exhaustive Unicode equivalence follows from a finite corpus.

## Header conversion and encoding

`HeaderConversionProbe.java` executes Spring 7.1.0 `DefaultConversionService`
for repeated String/Integer values, empty values, hexadecimal prefixes,
whitespace and conversion failures. `HeaderEncodingProbe.java` executes the
Netty buffer operation used by `HttpHeadersEncoder` for outbound values. It
checks Latin-1 bytes and replacement of larger UTF-16 code units; it is not a
full Java HTTP-server integration test.

Use the binary artifacts recorded in `header-provenance.json` and the JDK/Netty
versions in `charset-provenance.json`. Compile each probe into the temporary
directory with `javac -sourcepath '' -d /tmp/nanofaas-charset-oracle -cp ...`, then
run the class with `java -cp ... HeaderConversionProbe` or `HeaderEncodingProbe`.
Include only binary JARs in the classpath. Source JARs are provenance/reference
material: putting them on javac's classpath can trigger unwanted implicit
compilation of their sources.

## Independent truncated UTF-8 prefixes

`CharsetPrefixProbe.java` checks additional prefixes absent from the committed
4,503-case corpus, using the same actual Netty/JDK decoder and binary classpath.
Run it with `eda0 edbf f09080 f48f e0a0 e080 f490 f080`. The first five yield one
U+FFFD each; the last three yield two U+FFFD each. Source and output hashes are
recorded in `charset-provenance.json`. The two truncated surrogate prefixes
`eda0` and `edbf` are also covered through real HTTP in `text_charset_review`.
The original corpus remains unchanged.

## Configuration binding and metric profiles

`EmptyBindingProbe.java` runs the actual Spring Boot 4.2.0 `Binder` against
three property classes from the pinned NanoFaaS checkout. Its 25 cases distinguish
empty, whitespace-only, zero, negative and positive values. Empty primitive
`long` inputs fail binding; the two nullable HTTP integer inputs normalize to
their defaults. The HTTP probe includes the `max-connections: 500` property
present in `application.yml`, so that the record is bound even when the tested
field is absent. Duration rows prepare the next configuration increment and do
not mean that canonical duration inputs are implemented in Rust.

`MetricsProfileProbe.java` checks the exact `String.trim()` and
`toUpperCase(Locale.ROOT)` operations used by Java before enum lookup. The six
cases cover ordinary whitespace, C0 controls, non-breaking/Unicode spaces and
Unicode uppercase mappings. Both probes' outputs and hashes are committed;
`configuration-provenance.json` identifies the official binary artifacts.

Place those six binary JARs in `/tmp/nanofaas-config-oracle`, then run with the
recorded JDK and the Java checkout at the pinned commit:

```sh
oracle_dir=/tmp/nanofaas-config-oracle
java_source=../nanofaas
oracle_cp="$oracle_dir/spring-boot-4.2.0.jar:$oracle_dir/spring-core-7.1.0.jar:$oracle_dir/spring-beans-7.1.0.jar:$oracle_dir/spring-context-7.1.0.jar:$oracle_dir/spring-expression-7.1.0.jar:$oracle_dir/commons-logging-1.3.5.jar:$oracle_dir"
javac -sourcepath '' -d "$oracle_dir" -cp "$oracle_cp" \
  "$java_source/platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/config/ExecutionStoreProperties.java" \
  "$java_source/platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/InvocationCapacityProperties.java" \
  "$java_source/platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/config/HttpClientProperties.java" \
  tools/java-oracles/EmptyBindingProbe.java tools/java-oracles/MetricsProfileProbe.java
java -Xmx32m -cp "$oracle_cp" EmptyBindingProbe > "$oracle_dir/empty-binding-results.tsv"
java -Xmx32m -cp "$oracle_cp" MetricsProfileProbe > "$oracle_dir/metrics-profile-results.tsv"
cmp tools/java-oracles/empty-binding-results.tsv "$oracle_dir/empty-binding-results.tsv"
cmp tools/java-oracles/metrics-profile-results.tsv "$oracle_dir/metrics-profile-results.tsv"
```

This is binding through `MapConfigurationPropertySource`, not a full Java
server or a test of environment-property precedence. Rust process tests verify
its own environment and CLI precedence separately. The Java classes are compiled
only into the temporary oracle directory; the reference checkout and SDKs are
unchanged.
