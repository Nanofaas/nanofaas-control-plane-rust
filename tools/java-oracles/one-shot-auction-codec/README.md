# Java one-shot auction wire fixtures

These fixtures exercise the original Java `AuctionCodec` in NanoFaaS commit
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. They cover all seven batch
phases, the logical V2 envelope, their nullable message slots and the
64-bit flow quantities carried in a bid. The codec emits full-precision
ISO timestamps. The decoder also accepts numeric epoch seconds with a
fractional part.

From the Rust repository root, with the sibling `../nanofaas` checkout,
JDK 25 and a classpath containing Jackson core and databind 3.1.8 and
annotations 2.21:

```sh
sh tools/java-oracles/one-shot-auction-codec/run.sh "$JACKSON_CLASSPATH" inspect \
  | diff -u tools/java-oracles/one-shot-auction-codec/results.tsv -
```

The `inspect` cases verify strict decoding of fields, phases, price types
and null payload slots. The results are reference inputs for the pending
Rust transport codec.
