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
