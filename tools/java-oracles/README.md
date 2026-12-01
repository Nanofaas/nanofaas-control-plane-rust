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
