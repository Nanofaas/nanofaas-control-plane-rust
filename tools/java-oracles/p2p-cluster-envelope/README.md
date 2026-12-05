# Java P2P cluster envelope

This probe runs the unchanged NanoFaaS `PeerClusterCodec` from
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with ScalaCube 2.7.12. It
encodes and decodes two valid messages without opening a socket. The
samples contain synthetic node identities and loopback addresses.

| Message | Decoded payload | Envelope bytes |
| --- | --- | --- |
| `p2p.req` | Opaque `byte[]` with application topic and correlation ID in headers | 117 |
| `sc/membership/sync` | `SyncData` containing one live `MembershipRecord` and a `Member` | 404 |

Both envelopes start with the Java object stream header `aced0005`.
An implementation of the NanoFaaS application payload codecs alone
cannot join a Java cluster. Mixed-cluster acceptance requires the TCP
framing, membership and failure-detection exchanges, plus an actual
mixed-cluster test. The scope of these fixtures is codec bytes.

The TCP handler in `scalecube-transport-netty` 2.7.12 uses a four-byte
length prepender and a decoder that strips those four bytes.
`TransportConfig.DEFAULT_MAX_FRAME_LENGTH` is 2,097,152 bytes for
the entire frame. The private Rust framing tests send both payloads
through a fragmented stream and check the prefix and read limit.
This exercises frame handling without a membership service.

Run from the Rust checkout with a JDK 25 on PATH and the pinned Java
commit present in the sibling checkout.

```sh
set -eu
fixture="$PWD/tools/java-oracles/p2p-cluster-envelope"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
java_src=platform/modules/p2p-discovery/src/main/java/it/unimib/datai/nanofaas/modules/p2pdiscovery
git -C ../nanofaas show "$base:$java_src/PeerClusterCodec.java" > "$scratch/PeerClusterCodec.java"
for name in scalecube-cluster scalecube-cluster-api scalecube-transport-api; do
  curl -fsS "https://repo.maven.apache.org/maven2/io/scalecube/$name/2.7.12/$name-2.7.12.jar" \
    -o "$scratch/$name-2.7.12.jar"
done
(cd "$scratch" && sha256sum -c "$fixture/scalecube.sha256")
javac -cp "$scratch/*" -d "$scratch/classes" \
  "$scratch/PeerClusterCodec.java" "$fixture/PeerClusterEnvelopeProbe.java"
java -cp "$scratch/classes:$scratch/*" \
  it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerClusterEnvelopeProbe \
  > "$scratch/wire.tsv"
diff -u "$fixture/wire.tsv" "$scratch/wire.tsv"
```
