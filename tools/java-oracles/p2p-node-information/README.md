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
