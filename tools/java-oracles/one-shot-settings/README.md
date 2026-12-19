# One-shot configuration and revision publication

The probe uses the mapper options from the pinned Java `OneShotController`
and compiles the original settings records at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. It covers omitted and explicit
session IDs, duration and instant representations, cloud authority and
replica negotiation settings. The input fixture is the upstream example.

From the Rust repository root, with `JAVA_REPO` pointing to the Java checkout, JDK 25, and
Jackson core and databind 3.1.8 and annotations 2.21 on the Java classpath:

```sh
sh tools/java-oracles/one-shot-settings/run.sh "$JACKSON_CLASSPATH" \
  | diff -u tools/java-oracles/one-shot-settings/results.tsv -
cargo test --locked --offline --no-default-features --features forecasting,runtime-config -p nanofaas-control-plane --lib offload_
sh scripts/check_architecture.sh
```

DeepSeek supplied the settings and revision-store draft. Independent review
kept its validated domain types and Java duration grammar. The final gate
uses bounded typed decoding, preserves the URI text for publication, and
checks current capabilities when publishing a revision. The epoch builder
borrows that revision directly. The shared decoder also checks calibration
profiles for named JSON objects and finite decimal values.

The controller’s intermediate JSON tree loses 89 ns from the numeric demo
anchor. Rust preserves the same value as Java’s direct binding and ISO
representation. Instant values must fit the Jiff timestamp range. The
operational config caps durations at 24 hours, and cloud URLs must parse
as HTTP or HTTPS endpoints with a valid port. Public route and live epoch
coordination are pending. [Java issue #324](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/324)
