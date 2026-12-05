# Java P2P node information wire fixtures

The three lines in `wire.jsonl` come from the original Java encoder at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. They exercise a populated
snapshot, an empty available category alongside disabled and unavailable
categories, and replacement of an oversized category with
`LIMIT_EXCEEDED`. All three round-trip through the Java decoder. Timestamps
are RFC 3339 strings with nanosecond precision. Absent observations
retain explicit null fields.

The probe also verifies that the decoder accepts a shallow unknown field
and rejects a different peer identity, trailing JSON and excessive
nesting in an unknown field. It exercises application messages in memory.

Use JDK 25 and the locally cached Jackson jars from
[the lifecycle oracle](../container-delete-namespace/README.md). Run from
the Rust repository with the Java checkout beside it.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
module=platform/modules/p2p-discovery/src/main/java/it/unimib/datai/nanofaas/modules/p2pdiscovery
inventory=platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/deployment/ImageInventory.java
for path in "$module/NodeInformation.java" "$module/NodeInformationCodec.java" "$inventory"; do
  git -C ../nanofaas archive "$base" "$path" | tar -xf - -C "$oracle_dir"
done
javac -cp "$JAVA_ORACLE_CLASSPATH" -d "$oracle_dir/classes" \
  "$oracle_dir/$module/NodeInformation.java" "$oracle_dir/$module/NodeInformationCodec.java" \
  "$oracle_dir/$inventory" tools/java-oracles/p2p-node-information/NodeInformationWireProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.p2pdiscovery.NodeInformationWireProbe > "$oracle_dir/wire.jsonl"
cmp tools/java-oracles/p2p-node-information/wire.jsonl "$oracle_dir/wire.jsonl"
```

## Private Rust codec

The control-plane tests decode and re-encode all three fixtures byte for
byte. The codec is compiled for tests and uses the existing JSON and time
dependencies. It does not expose a P2P endpoint or change the release
binary. Run the focused suite with the pinned Rust toolchain.

```sh
cargo test --locked --offline -p nanofaas-control-plane \
  --no-default-features --lib p2p_node_information
```

The Java probe also verifies that a category source with 9,000 accented
BMP characters is accepted and that property names have a separate
limit from string values. The Rust suite counts UTF-16 units for both
and checks the 1 MiB body, 300 KiB normalized category and 5,000-entry
limits. It rejects oversized string values consistently across calls.
The Java result can depend on previous decoder activity.
[Java issue #345](https://github.com/Nanofaas/nanofaas/issues/345)

Before enabling discovery, the preview needs a decision on legacy
input forms and token-by-token constraints. Java accepts numeric
`Instant` values. Rust accepts the timestamp strings emitted by Java.
Rust checks the retained JSON tree after duplicate keys have collapsed.
That check does not cover discarded values or promise identical Jackson
coercion and decimal formatting at the limits. The fixtures exercise
application payloads independently of peer membership and transport.
