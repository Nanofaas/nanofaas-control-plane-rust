# Invocation endpoint announcements

The private P2P preview polls selected neighbors on
`nanofaas.endpoint.v1`. Configure `nanofaas.p2p.invocation-uri` to publish a
local endpoint with the node id and a fresh run incarnation. The internal
roster includes an announcement for up to 15 seconds and drops it when the
member or selection generation changes. The offload service still needs to
be mounted in the binary.

The wire stores the original URI spelling. Rust parses decimal IPv4 octets
before constructing the HTTP URL. The preview rejects endpoints the HTTP
URL parser cannot represent, including scoped IPv6 literals and ports
above 65535. The pinned Java record admits an unusable port such as 99999.
[Java issue #347](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/347)

## Local verification

Use the original `PeerCluster` classpath described in the
[membership oracle](../p2p-membership/README.md#local-binary-membership-preview).
`JAVA_REPO` identifies the read-only Java checkout.

```sh
baseline=8a681ff4a83badd28f8350f68f227737e8cb5ce8
probe_dir=$(mktemp -d)
trap 'rm -rf -- "$probe_dir"' EXIT
source_path=$(git -C "$JAVA_REPO" ls-tree -r --name-only "$baseline" |
  awk '/\/PeerEndpoint.java$/ {print; exit}')
git -C "$JAVA_REPO" show "$baseline:$source_path" > "$probe_dir/PeerEndpoint.java"
javac -encoding UTF-8 -cp "$NANOFAAS_JAVA_MEMBERSHIP_PROBE_CLASSPATH" \
  -d "$probe_dir" "$probe_dir/PeerEndpoint.java" \
  tools/java-oracles/p2p-endpoint/EndpointPeerProbe.java
cargo build --locked --offline -p nanofaas-control-plane --no-default-features \
  --features p2p-membership-preview --bin nanofaas-control-plane
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec python3 -B tools/java-oracles/p2p-endpoint/check_endpoint.py "$1" "$2"' \
  sh "${CARGO_TARGET_DIR:-target}/debug/nanofaas-control-plane" \
  "$probe_dir:$NANOFAAS_JAVA_MEMBERSHIP_PROBE_CLASSPATH"
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features p2p-membership-preview --lib runtime_roster_accepts_announced_endpoints
```

Java observes the Rust poll, requests Rust's announcement, and validates
the returned fields with the original Java record. The Rust runtime test
checks the roster after a mismatched identity, a valid announcement and
departure. The test clock separately covers exact expiry and replacement
at the same address.

The x86-64 Linux preview release weighed 10,483,992 bytes. Its SHA-256 was
`cf6576c7599f4818a675e81eca5c2952196a8cb6c4598476011e2e830cee9237`.
