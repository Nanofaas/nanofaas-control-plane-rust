# Java P2P cluster envelope

This probe runs the unchanged NanoFaaS `PeerClusterCodec` from
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with ScalaCube 2.7.12. It
encodes and decodes five valid messages for the static fixtures. The
samples contain synthetic node identities and loopback addresses.

| Message | Decoded payload | Envelope bytes |
| --- | --- | --- |
| `p2p.req` | Opaque `byte[]` with application topic and correlation ID in headers | 117 |
| `sc/membership/sync` | `SyncData` containing one live `MembershipRecord` and a `Member` | 404 |
| `p2p.res` | Opaque `byte[]` with the request correlation ID in its headers | 95 |
| `p2p.msg` | Empty `byte[]` with a Unicode topic and no correlation ID | 98 |
| `sc/membership/syncAck` | Correlated `SyncData` with three records | 548 |

All five envelopes start with the Java object stream header `aced0005`.
An implementation of the NanoFaaS application payload codecs alone
cannot join a Java cluster. Mixed-cluster acceptance requires the TCP
framing, membership and failure-detection exchanges, plus an actual
mixed-cluster test. The scope of these fixtures is codec bytes.

The TCP handler in `scalecube-transport-netty` 2.7.12 uses a four-byte
length prepender and a decoder that strips those four bytes.
`TransportConfig.DEFAULT_MAX_FRAME_LENGTH` is 2,097,152 bytes for
the entire frame. The private Rust framing tests send the payloads
through a fragmented stream and check the prefix and read limit.
The opt-in TCP test starts the Java probe as a client. Java encodes a
request with the production codec and sends it over loopback. Rust checks
the incoming bytes against the Java fixture, decodes the application request
and uses the decoded correlation ID to construct the reply. Java decodes
the reply and checks its correlation ID, sender and payload. Rust's
private writer emits only the fixed application headers and a byte array.
Header strings use Java's 16-bit-length modified UTF format, including
supplementary characters encoded as UTF-16 code units. The writer bounds
the result by the TCP frame limit. The application exchange and the membership sync use the same TCP framing.

The Java probe also accepts `--membership-exchange PORT`. It sends the
`membership-sync` fixture with the same four-byte frame prefix and
accepts a `membership-sync-ack` frame from the listener. It compares all
headers and each record's ID, alias, address, namespace, status and
incarnation. The ack includes null and empty aliases, supplementary Unicode,
a suspect member and a repeated `ALIVE` state. In a local loopback check,
Java accepted the fixture and rejected valid messages with the wrong
correlation or member ID. This is a ready-to-run acceptance peer for the
Rust sync codec. Joining a cluster and detecting peer loss require separate tests.

Run from the Rust checkout with a JDK 25 on PATH and the pinned Java
commit present in the sibling checkout.

```sh
set -eu
fixture="$PWD/tools/java-oracles/p2p-cluster-envelope"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
java_src=platform/modules/p2p-discovery/src/main/java/it/unimib/datai/nanofaas/modules/p2pdiscovery
git -C "$JAVA_REPO" show "$base:$java_src/PeerClusterCodec.java" > "$scratch/PeerClusterCodec.java"
for name in scalecube-cluster scalecube-cluster-api scalecube-transport-api; do
  curl -fsS "https://repo.maven.apache.org/maven2/io/scalecube/$name/2.7.12/$name-2.7.12.jar" \
    -o "$scratch/$name-2.7.12.jar"
done
(cd "$scratch" && sha256sum -c "$fixture/scalecube.sha256")
javac -encoding UTF-8 -cp "$scratch/*" -d "$scratch/classes" \
  "$scratch/PeerClusterCodec.java" "$fixture/PeerClusterEnvelopeProbe.java"
java -cp "$scratch/classes:$scratch/*" \
  it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerClusterEnvelopeProbe \
  > "$scratch/wire.tsv"
diff -u "$fixture/wire.tsv" "$scratch/wire.tsv"

NANOFAAS_JAVA_CLUSTER_PROBE_CLASSPATH="$scratch/classes:$scratch/*" \
  cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
    --lib exchanges_java_application_messages_over_tcp -- --ignored
```
