# One-shot service profile uploads

The probe compiles the original Java service profile store and its three
local dependencies from NanoFaaS commit
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. It reads the test profile from that
commit. `profile.json` is the same fixture, included by the Rust test.
`results.tsv` records whether each upload succeeds, conflicts or is invalid.
Successful rows include the revision, SHA-256 digest and original byte count.

From the Rust repository root, use a sibling `../nanofaas` checkout, JDK 25,
and a Java classpath with Jackson core and databind 3.1.8 and annotations 2.21.
The script accepts a directory wildcard in its classpath argument.

```sh
sh tools/java-oracles/one-shot-service-profiles/run.sh "$JACKSON_CLASSPATH" \
  | diff -u tools/java-oracles/one-shot-service-profiles/results.tsv -
cargo test --locked --offline --no-default-features --features async-queue -p nanofaas-control-plane --lib service_profiles
```

The Rust tests also cover concurrent compare-and-set, retained immutable
snapshots and compatibility checks for the profile's environment, purpose
and function set. The module is test-only until the one-shot configuration
and lifecycle are ready. The byte quota accounts for the uploads represented
by the current entries, as in Java. The store holds only the decoded evidence
and a raw byte count. In-flight epochs can retain their previously acquired
snapshot through a replacement.

The published Java schema accepts both lists above 128 items, while Java's
store rejects them. The port's schema sets `maxItems` to 128 for `functions`
and `coLocation`. A Rust test uploads lists of distinct names at sizes 128
and 129 and verifies that the published bounds describe the actual behavior.
[Upstream issue and Java reproduction](https://github.com/Nanofaas/nanofaas/issues/322)
