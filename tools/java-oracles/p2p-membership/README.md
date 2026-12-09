# Java P2P membership lifecycle

This oracle runs the original `PeerCluster` and `PeerClusterCodec` from
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with ScalaCube 2.7.12. Two peers
exchange an application request after `ADDED`. The joining peer leaves
and the anchor reports `REMOVED`. A replacement identity then joins on
the exact same IP and port, and the same request succeeds. The test
checks that the departed peer is no longer visible and that both replies
preserve their UTF-8 bytes.

Three runs with JDK 25 passed in Linux user and network namespaces with
only loopback brought up. This is a Java-to-Java reference for membership
acceptance. A second probe runs the joining peer in a child JVM, exercises
an echo, then kills the process and waits for `REMOVED` without a graceful
leave. It checks the visible membership and the removed address, with a
30-second test timeout. All three runs passed locally in separate loopback
namespaces. A readiness message sent after the child’s start completes gates
the echo. Waiting only for the anchor’s `ADDED` event had produced echo
timeouts while the child was starting. A mixed Rust/Java join and partition
recovery need separate runtime evidence.

The local classpath contains the modules below. The Boot 4.2.0 and Reactor
2026.0.0 BOMs select the versions of Reactor and Netty used here.

| Maven group | Artifacts | Version |
| --- | --- | --- |
| `io.scalecube` | `scalecube-cluster`, `scalecube-cluster-api`, `scalecube-transport-api`, `scalecube-transport-netty` | `2.7.12` |
| `io.projectreactor` | `reactor-core` | `3.9.0` |
| `io.projectreactor.netty` | `reactor-netty-core` | `1.4.0` |
| `org.reactivestreams` | `reactive-streams` | `1.0.4` |
| `io.netty` | `netty-buffer`, `netty-codec-base`, `netty-codec-dns`, `netty-codec-http`, `netty-codec-http2`, `netty-common`, `netty-handler`, `netty-handler-proxy`, `netty-resolver`, `netty-resolver-dns`, `netty-transport`, `netty-transport-native-unix-common` | `4.2.20.Final` |
| `org.slf4j` | `slf4j-api` | `2.0.20` |

From the Rust checkout with the Java checkout beside it (or set `JAVA_CHECKOUT`), set `JARS` to
an absolute directory containing those files and put JDK 25 on `PATH`.
The commands require Linux unprivileged user and network namespaces and `ip`.

```sh
set -eu
fixture="$PWD/tools/java-oracles/p2p-membership"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
(cd "$JARS" && sha256sum --check "$fixture/dependencies.sha256")
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source_dir=platform/modules/p2p-discovery/src/main/java/it/unimib/datai/nanofaas/modules/p2pdiscovery
for class in PeerCluster PeerClusterCodec; do
  git -C "${JAVA_CHECKOUT:-../nanofaas}" show "$base:$source_dir/$class.java" > "$scratch/$class.java"
done
# Set TRACE_MEMBERSHIP=1 to log message shapes through the original codec.
if [ "${TRACE_MEMBERSHIP:-0}" = 1 ]; then
  sed 's/messageCodec(new PeerClusterCodec())/messageCodec(new TracingPeerClusterCodec())/' \
    "$scratch/PeerCluster.java" > "$scratch/PeerCluster.traced"
  cmp -s "$scratch/PeerCluster.java" "$scratch/PeerCluster.traced" && exit 1
  mv "$scratch/PeerCluster.traced" "$scratch/PeerCluster.java"
fi
javac -encoding UTF-8 -cp "$JARS/*" -d "$scratch/classes" \
  "$scratch/PeerCluster.java" "$scratch/PeerClusterCodec.java" "$fixture/"*.java
# Set PEER_PROBE=PeerFailureProbe to exercise abrupt process loss.
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec java -Dreactor.netty.ioWorkerCount=2 -Dio.netty.transport.noNative=true \
    -Dnanofaas.oracle.captureControl="$3" -cp "$1" \
    "it.unimib.datai.nanofaas.modules.p2pdiscovery.$2"' \
  sh "$scratch/classes:$JARS/*" "${PEER_PROBE:-PeerMembershipProbe}" "${CAPTURE_CONTROL:-false}"
```

For the refactored Java package at `6ff0ec44`, use the same checked JARs
and probe sources. In addition to `PeerCluster.java` and its package-private
`PeerClusterCodec.java` adapter, compile `wire/PeerClusterCodec.java` and
`wire/ScaleCubeWireCodec.java` from that commit. Keep the two codec sources
in separate directories because they share a filename. With both classpaths,
run the ignored `p2p_frame::tests` and
`rust_request_is_answered_by_the_original_java_peer` library tests with
`p2p-discovery` enabled and the matching `NANOFAAS_JAVA_*_CLASSPATH` variables.
Use the original capture SHA for reproducing historical fixtures.

With tracing enabled, a test-only wrapper delegates both directions to the
original codec and reports each distinct direction, qualifier, Java payload
class and sorted header names. [Observed message types](observed-message-types.tsv)
records the outgoing shapes from one run. All nine were also decoded by
their Java receivers. The sample includes metadata retrieval and direct
failure-detector pings alongside membership sync, gossip and the application
echo. Timed messages can vary across runs. The sample contains no payload
bytes or header values and does not enumerate every protocol case.

To sample genuine outbound membership messages, set `TRACE_MEMBERSHIP=1`
and `CAPTURE_CONTROL=true` before running the default membership probe.
The test-only wrapper copies the bytes written by the original serializer
to the network stream once per control qualifier. It keeps application
payloads out of those samples.

[Observed control bytes](observed-control-wire.tsv) records the first
run, one qualifier, byte count and hexadecimal envelope per line. All
three loopback runs captured the seven observed control qualifiers and
their Java receivers decoded each qualifier. The synthetic identities,
ephemeral ports and correlation IDs can change between runs. Compare
qualifiers and decode the dynamic fields when checking new captures.
The checked-in bytes give a stable input for the typed Rust codecs.
This sample covers the join and the observed direct detector exchanges.
It does not cover indirect failure detection or partition recovery.

## Metadata correlation gates admission

Run the same Java oracle with `TRACE_MEMBERSHIP=1` and
`PEER_PROBE=PeerMetadataProbe`. Its test codec rewrites only the `cid` of
outgoing `sc/metadata/resp` frames, preserving the valid payload and sender.
The probe waits for one rewritten frame and observes the anchor for 3.5
seconds, beyond ScalaCube's default 3-second metadata timeout. The anchor
emits no `ADDED` event and its member list excludes the joining peer.
After restoring normal serialization, the same join is admitted and the
reported member address matches the joining endpoint. Three isolated
loopback runs passed. The normal join, address reuse and process-loss
probes also passed with metadata rewriting disabled.

The metadata request carries the target `Member`. The pinned ScalaCube
implementation compares the target's ID to the local member's ID, then
returns the local member and metadata, using the request's `cid` and
sending to its `sender` address. The captured production response contains
a five-byte serialized null (`aced000570`). At the pinned NanoFaaS revision
`PeerCluster` uses the default ScalaCube metadata configuration. NanoFaaS
publishes its application-level node information on the separate
[`nanofaas.node-info.v1` exchange](../p2p-node-information/README.md).
The Rust join needs the correlated control exchange and the default
response. Application data stays on its existing typed topic.


## Codec Rust per sync e syncAck

Il test Rust `captured_java_sync_and_ack_round_trip_exactly` decodifica
entrambi i frame Java del join e li riscrive byte per byte. Un altro
test verifica gli alias Unicode, i riferimenti condivisi del membro
e del record e gli stati `SUSPECT` e `LEAVING`. Il codec Rust applica
il limite di frame ScalaCube e il massimo di 10.000 record del codec
Java. Riconosce solo i descrittori e i tipi previsti per sync e
syncAck.

Una prova locale con JDK 25 e `PeerClusterCodec` del commit fissato
ha letto un ack sintetico generato da Rust e l’ha riscritto. Rust ha
decodificato la riscrittura preservando identità condivise, alias,
indirizzo, stati e incarnazioni. Questa verifica riguarda i payload
del codec. Il join di nodi misti richiede ancora l’integrazione dello
scambio metadata e dei messaggi di controllo.

## Precedence of membership records

The pinned ScalaCube `MembershipRecord.isOverrides` generates
[record-order.tsv](record-order.tsv). Each row gives the incoming status,
incarnation and the expected decisions for a missing record followed
by all statuses and incarnations in fixture order. The 420 decisions
cover signed integer endpoints and a peer whose address and alias have
changed. The Rust test checks those decisions within one member ID.
The membership service still owns metadata admission, special handling
of a peer that is leaving, and suspicion timers.

The commands regenerate the table using the pinned classpath above
and run the Rust comparison.

```sh
main=it.unimib.datai.nanofaas.modules.p2pdiscovery.MembershipRecordOrderProbe
java -cp "$scratch/classes:$JARS/*" "$main" > "$scratch/record-order.tsv"
cmp "$scratch/record-order.tsv" "$fixture/record-order.tsv"
cargo test --locked -p nanofaas-control-plane --no-default-features --lib membership_record_order_matches_pinned_scalecube
```

## ScalaCube metadata wire codec

The Rust test `captured_java_metadata_round_trips_exactly` asserts that
the captured request targets the same member identified by the response,
uses the same correlation ID, and preserves the five-byte serialized
null. The second capture, [metadata-multiblock.hex](metadata-multiblock.hex),
contains a JDK-generated response with a Unicode member alias and a
synthetic opaque payload spanning three Java block-data records.
`captured_java_multiblock_metadata_round_trips_exactly` verifies the
fields, payload bytes and exact encoding. Both tests run with:

```sh
cargo test --locked -p nanofaas-control-plane --no-default-features --lib p2p_membership_sync
```

With the same pinned jars and compiled classes as above, this probe
regenerates the synthetic fixture and accepts a hexadecimal frame to
check its contents with the original Java codec. It needs no sockets.

```sh
main=it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerMetadataWireProbe
java -cp "$scratch/classes:$JARS/*" "$main" > "$scratch/metadata-multiblock.hex"
cmp "$scratch/metadata-multiblock.hex" "$fixture/metadata-multiblock.hex"
java -cp "$scratch/classes:$JARS/*" "$main" "$(cat "$scratch/metadata-multiblock.hex")"
```

The pinned Java codec also accepted the frame decoded and re-encoded
by Rust. Rust carries the embedded bytes opaquely and caps reads at
the remaining input inside the ScalaCube frame limit. The codec tests
cover wire format. The Java correlation probe above covers admission
behavior in Java. Rust transport still needs its own correlated exchange
and mixed-node lifecycle test.

## ScalaCube membership gossip wire codec

The Rust codec handles `sc/gossip/req` containing records on
`sc/membership/gossip`, the form NanoFaaS uses for membership. The
captured live-join request re-encodes byte for byte. The JDK-generated
[gossip-multiple.hex](gossip-multiple.hex) checks distinct origin and
forwarder IDs, shared record and member references, Unicode, and a
sequence above the 32-bit range. The pinned Java codec also accepted
Rust's re-encoding of that batch. The decoder applies the ScalaCube
frame limit and Java's 10,000-entry cap. Gossip history, delivery and
peer lifecycle belong to the owning service.

The commands regenerate the fixture from the pinned classpath above
and run the focused Rust tests.

```sh
main=it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerMembershipGossipWireProbe
java -cp "$scratch/classes:$JARS/*" "$main" > "$scratch/gossip-multiple.hex"
cmp "$scratch/gossip-multiple.hex" "$fixture/gossip-multiple.hex"
cargo test --locked -p nanofaas-control-plane --no-default-features --lib p2p_membership_sync::gossip
```

## Membership namespaces and bootstrap

The bootstrap owns outgoing sync correlations and accepts each
matching ack once before ScalaCube's three-second timeout. Metadata
requests use the separate admission owner. As a seed, the bootstrap
holds each incoming acknowledgement until its metadata requests have
settled or the three-second deadline passes. Overlapping syncs reuse a
pending request for the same peer. The TCP caller retains current
records, sends the messages and publishes confirmed peers. The probes
below use the bootstrap both as a seed and as a joining peer.
Both probes use the Rust membership service to own current records,
publish confirmed peers and route frames through the TCP transport.
The service keeps bounded sends and advances to the next seed when
a startup sync expires. The transport tests check reuse of a connection
between frames, the deadline for a partial frame and shutdown with an
incomplete read. This transport runs in the test profile. The
control-plane process still needs its lifecycle wiring.

ScalaCube compares namespace path components for equality or ancestry.
The pinned Linux reference produces [namespace-relations.tsv](namespace-relations.tsv).
The Rust admission test runs through those cases. A second test
passes an unrelated record in a sync acknowledgement and checks that
it does not produce a metadata request.

The commands reproduce the reference table using the pinned classpath
compiled above and exercise the Rust bootstrap and namespace checks.

```sh
main=it.unimib.datai.nanofaas.modules.p2pdiscovery.MembershipNamespaceProbe
cut -f1,2 "$fixture/namespace-relations.tsv" > "$scratch/namespace-pairs.tsv"
java -cp "$scratch/classes:$JARS/*" "$main" "$scratch/namespace-pairs.tsv" > "$scratch/namespace-relations.tsv"
cmp "$scratch/namespace-relations.tsv" "$fixture/namespace-relations.tsv"
cargo test --locked -p nanofaas-control-plane --no-default-features --lib membership_bootstrap_
cargo test --locked -p nanofaas-control-plane --no-default-features --lib membership_namespaces_match_pinned_scalecube
```

## Mutual admission and graceful departure at a Java seed

The optional Rust test starts the original Java `PeerCluster` as a seed.
Rust sends `sync` with its local member, checks that Java's `syncAck`
matches the request and advertises the seed, then answers the seed's
metadata request with the returned correlation ID and serialized null.
Java must emit `ADDED` for the Rust ID and report the address in its
membership list. Rust independently requests metadata from the Java seed,
which advertises `localhost` as its host. The Rust neighbor table exposes
the seed only after a response for the pending membership record.
Explicit service shutdown publishes a `LEAVING` membership record over gossip.
Java must emit `REMOVED` and omit the Rust node from its visible membership. The Rust side uses the project codecs and TCP
framing from the test composition. Separate unit tests exercise duplicate
records, late replies after replacement, the three-second deadline and
capacity reuse. A running Rust membership service still needs its own
lifecycle, failure detection and gossip scheduling.

With the pinned sources, jars and classes compiled as above, leave
`TRACE_MEMBERSHIP` unset for the build and run the test in a loopback-only
namespace. The directory containing JDK 25's `java` must be on `PATH`.
The probe reserves stdout for its protocol events. If the classpath uses
the Gradle runtime and includes Logback, put this setting in the first
temporary class directory before starting the probes.

```sh
printf '%s\n' '<configuration><root level="OFF"/></configuration>' > "$scratch/classes/logback.xml"
```

```sh
export NANOFAAS_JAVA_MEMBERSHIP_PROBE_CLASSPATH="$scratch/classes:$JARS/*"
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec cargo test --locked --offline -p nanofaas-control-plane \
    --no-default-features --lib java_seed_admits_and_removes_a_rust_peer_over_tcp -- --ignored'
```


## Java peer joining a Rust seed

The second loopback probe starts the original Java `PeerCluster` with
the Rust listener address as a seed. Rust receives the startup `sync`,
requests metadata and waits for admission before producing `syncAck`
with the current membership records. Java then requests the Rust seed's
metadata and reports `ADDED` for the expected address. The unit test
`membership_seed_coalesces_metadata_and_replies_to_each_sync_on_timeout`
checks shared pending work and the acknowledgement after expiry.

Run both TCP directions in a local namespace using the same compiled
classes and classpath as above.

```sh
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec cargo test --locked --offline -p nanofaas-control-plane     --no-default-features --lib peer_over_tcp -- --ignored'
```


## Failure detector ping acknowledgements

The Rust codec re-encodes the captured ScalaCube `ping` and `pingAck`
byte for byte. The original Java codec generates
[ping-dest-gone.hex](ping-dest-gone.hex) for the other acknowledgement
outcome. A Rust test also round-trips the optional issuer as a shared
member reference.

The Java probe issues a ping for the Rust service's current member ID
and another for the previous ID at the same address. It uses the
original codec to check the correlated `DEST_OK` and `DEST_GONE`
replies over TCP. The same probe then starts two Java endpoints. The
issuer sends `pingReq` to Rust, the target replies to Rust and the
issuer receives the correlated acknowledgement. The
[ping-request.hex](ping-request.hex) fixture is generated by the
original Java codec and round-trips byte for byte. Concurrent relays
use bounded slots with the default 500 ms indirect probe lifetime.
A matching reply consumes its slot and an expired slot can be reused.

The service starts a probe each second while confirmed peers and
send slots are available in the test profile. It rotates through
peer IDs and uses the default 500 ms direct timeout. A fallback
keeps the correlation and samples up to three relays. The scheduler checks the
active phase and membership record before accepting the acknowledgement.
A confirmed `DEST_GONE` withdraws the previous identity. A native
Rust test replaces a node at the same address and observes that
withdrawal.

The commands reproduce the fixture with the pinned classpath above and
run the mixed TCP exchange.

```sh
main=it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerDirectPingWireProbe
java -cp "$scratch/classes:$JARS/*" "$main" DEST_GONE > "$scratch/ping-dest-gone.hex"
cmp "$scratch/ping-dest-gone.hex" "$fixture/ping-dest-gone.hex"
java -cp "$scratch/classes:$JARS/*" "$main" PING_REQ > "$scratch/ping-request.hex"
cmp "$scratch/ping-request.hex" "$fixture/ping-request.hex"
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec cargo test --locked --offline -p nanofaas-control-plane     --no-default-features --lib java_failure_detector_receives -- --ignored'
```


## Failure suspicion and recovery

A failed direct and indirect round marks a peer as suspected while keeping
it visible. Further failures do not extend the deadline. The [deadline
fixture](suspicion-deadlines.tsv) comes from ScalaCube's `ClusterMath` at
its default 1-second probe interval and multiplier of 5. For two members,
the deadline is 10 seconds. An acknowledgement from a suspected peer
prompts a correlated sync. A refutation with a newer incarnation clears
the deadline after metadata confirmation. Local Rust tests cover both
expiry and refutation. The mixed test terminates its own Java peer and
observes continued visibility followed by removal.

Use the original classes and pinned jars compiled above.

```sh
main=it.unimib.datai.nanofaas.modules.p2pdiscovery.SuspicionDeadlineProbe
java -cp "$scratch/classes:$JARS/*" "$main" > "$scratch/suspicion-deadlines.tsv"
cmp "$scratch/suspicion-deadlines.tsv" "$fixture/suspicion-deadlines.tsv"

export NANOFAAS_JAVA_MEMBERSHIP_PROBE_CLASSPATH="$scratch/classes:$JARS/*"
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec cargo test --locked --offline -p nanofaas-control-plane \
    --no-default-features --lib rust_seed_removes_a_failed_java_peer_over_tcp -- --ignored'
```

These probes run the membership task directly. The binary acceptance
check below uses the same task through server startup.

## Periodic sync

The membership task sends an existing SYNC snapshot to one address from the
deduplicated set of configured seeds and confirmed peers. It uses ScalaCube's
default 3-second interval, the existing correlation slots and metadata admission.
When the sender is saturated, it keeps no backlog of periodic rounds. The
local Rust test also exercises a full correlation window and missed ticks.

The mixed TCP test consumes the startup SYNC without replying, then starts
a Java seed on the same address with an empty seed list. Both peers must
publish each other after the periodic exchange. Set the membership classpath
as above with the original codec and all Java fixtures compiled.

```sh
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec cargo test --locked --offline -p nanofaas-control-plane \
    --no-default-features --lib rust_rediscovers_a_late_java_seed_over_tcp -- --ignored'
```


## Incoming membership gossip

The task feeds incoming membership gossip through the existing metadata gate
and failure deadlines. A suspected peer stays visible. A departure hides
the peer from consumers immediately and keeps its protocol record until
expiry or a terminal update. Repeated departures leave the original deadline
and membership view intact.

The mixed TCP test starts the original Java peer, waits for membership in both
directions, then asks Java to shut down normally. Rust must withdraw the peer
within five seconds, ahead of the failure suspicion deadline. Compile the
updated Java fixture and set the membership classpath as above.

```sh
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec cargo test --locked --offline -p nanofaas-control-plane \
    --no-default-features --lib rust_seed_observes_java_graceful_departure_over_tcp -- --ignored'
```

This check isolates incoming gossip from binary startup.
The reverse TCP probe verifies that explicit Rust shutdown announces departure
using the next incarnation, as ScalaCube does. The owner cancels ordinary sends first, encodes
one frame, and shares it between the bounded sends. They use a common
three-second budget. Confirmed peers take priority over seeds already tried,
which can have published this node before their own admission completes.
A Rust test checks that early shutdown notifies such a seed. Another checks
delivery to a reachable peer when a different peer has stopped abruptly.

## Membership gossip relay

The task relays newly applied `SUSPECT`, `LEAVING` and `DEAD` records for
confirmed identities to its remaining confirmed destinations. The relay
updates the outer sender while preserving every entry's origin and sequence.
The send budget and outbox already used for membership control messages
also cover the shared encoded relay frame. Repeated records that cause no
transition produce no relay.

On loopback, three Rust services first confirm membership. The test delivers
a departure only to the middle service and waits for the observer to
withdraw the departing member. A separate assertion checks the decoded
forwarded entry and verifies that a duplicate leaves the outbox empty.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib p2p_membership_departure_crosses_a_confirmed_relay
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib p2p_membership_gossip_shares_admission_and_expires_a_departure_once
```

## Originated membership gossip

The owner queues a new gossip sequence for a metadata-confirmed admission
learned through SYNC, a refutation, a locally detected suspicion, or a death.
When ALIVE came from gossip, the correlated metadata request retains its
origin and sequence until confirmation. Graceful shutdown uses the same
local sequence as the regular gossip rounds.

Rounds sample up to three confirmed destinations at 200 ms intervals while
updates are pending. The retransmission window follows ScalaCube's default
multiplier of three and retains at most one update per member ID, within the
service's capacity. Superseding a record removes the older scheduled version.
A round shares encoded chunks through the existing send slots. Updates can
expire while those slots are busy. Public module composition remains open.

The local witness joins through metadata, answers ordinary probes, and
receives the locally generated `SUSPECT` and `DEAD` gossip after a third peer
drops its handle. Those are gossip messages on the wire, separate from the
periodic SYNC records. The test checks both the originating ID and the
sequence. A scheduler test also checks expiry, coalescing, and the next
sequence for a graceful departure.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib p2p_membership_gossips_locally_detected_suspicion_and_death
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib replacements_keep_the_latest_event_and_departure_uses_the_same_sequence
```

## Local binary membership preview

The private `p2p-membership-preview` Cargo feature starts membership from
the control plane's normal lifecycle. The master switch
`nanofaas.p2p.enabled` defaults to false. When enabled for this preview,
set `nanofaas.p2p.external-host` to an explicit advertised hostname or IP.
The port defaults to 0 and the actual bound port is advertised.
`nanofaas.p2p.node-id` and the comma-separated `nanofaas.p2p.seeds` are optional.
The preview uses a shared internal capacity of 16 for membership and transport
work. The core profile excludes this runtime. The public `p2p-discovery`
feature selects the same runtime and adds its administrative OpenAPI fragment.

With the pinned Java fixture classpath described above, the following builds
the preview and tests it in a loopback-only namespace.

```sh
cargo build --locked --offline -p nanofaas-control-plane --no-default-features \
  --features p2p-membership-preview
binary="${CARGO_TARGET_DIR:-target}/debug/nanofaas-control-plane"
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec python3 -B tools/java-oracles/p2p-membership/check_binary.py "$1" "$2"' \
  sh "$binary" "$NANOFAAS_JAVA_MEMBERSHIP_PROBE_CLASSPATH"
```

The check covers disabled startup, joining a Java seed with fixed and
ephemeral ports, a graceful departure and closure of the listening socket.

The first x86-64 Linux preview release built with `cargo build --release --no-default-features`
weighed 7,576,232 bytes for core and 8,002,760 bytes with the preview. The
preview binary SHA-256 was
`171c8b44cb71a79a8c9742c300f5a6fa87527669fac5b9a3a00b9b22cd2e22e4`.
Sampling the Rust process's `VmHWM` before shutdown during this same smoke
gave 5,496 KiB when disabled, 5,628 KiB with a fixed port and 5,528 KiB with
an ephemeral port. The check used one seed and only loopback traffic.

Repeating the binary smoke with originated gossip enabled gave an
8,035,560-byte release (SHA-256 `66b3fec789483097d3e708744c462fc4e004bb9792647ee04080acdca522dfb0`).
The largest observed Rust `VmHWM` before shutdown was 5,668 KiB.


## Neighbor limits from startup configuration

With `p2p-membership-preview`, startup accepts
`nanofaas.p2p.max-neighbors` and `nanofaas.p2p.max-latency-ms`. An omitted or
empty property leaves the corresponding limit unset. Zero neighbors keeps
automatic peers inactive. A latency limit must be finite and positive.
The existing settings owner applies the startup values, the persisted
operator configuration and then the saved API overrides in that order.

The local process test starts two control planes and sets
`NANOFAAS_P2P_MAXNEIGHBORS=0` on the joining node. The seed remains visible
in the roster with `active: false` and `reason: over-max-neighbors`. The
startup tests also verify numeric binding, value rejection, precedence and
rejection of the properties when the private feature is absent.

```sh
cargo test --locked --offline --no-default-features \
  --features p2p-membership-preview -p nanofaas-control-plane \
  --test p2p_membership_process
```

### Read the effective configuration

With P2P administration enabled, `GET /v1/admin/p2p/config` reports the
effective neighbor limits and sharing flags in `effective`, alongside the
loaded `overrides`. An explicit null in the persisted overrides stays
visible and clears the corresponding effective limit. The process test
checks the 404 with administration disabled, the precedence of the
operator file over startup values, and the explicit null in both fields.
The handler reads the same validated settings that the PATCH updates.

### Change the effective configuration

`PATCH /v1/admin/p2p/config` validates the complete JSON object before
applying it. An explicit `null` removes a limit. Sharing flags require
booleans. A rejected patch leaves the active roster, served node information
and configuration unchanged. A successful response contains the same view as
GET, after the new limits and sharing policy are observable. The membership
writer saves settings together with peer modes in the existing YAML layout.

The process test starts two nodes on loopback. It verifies invalid rejection,
immediate roster and cache changes, and restoration after orderly shutdown
with two PATCH requests and a peer PUT issued concurrently. A separate cache
unit test fences samples collected before a disable and re-enable sequence.

The local review also passed 629 resolved dependency profiles and nine
source-visible rules with the intentional violation fixtures. The existing
[extraction limits](../../../docs/architecture/source-rules.md#scope) apply
to the source report. Task ownership and shutdown ordering were reviewed
against the code and the process test.

```sh
cargo test --locked --offline -p nanofaas-control-plane \
  --features p2p-membership-preview --test p2p_membership_process \
  admin_config_patch_updates_projections_and_survives_restart
cargo test --locked --offline -p nanofaas-control-plane \
  --features p2p-membership-preview --lib \
  p2p_node_cache::tests::reenable_discards_a_sample_started_before_disable
```

### Change a peer mode

`PUT /v1/admin/p2p/peers/{id}` accepts `AUTO`, `FORCE_ACTIVE` or
`EXCLUDED` when P2P administration is enabled. `AUTO` removes the API
override. Unknown peer IDs may have overrides before they join. The
number of overrides is independent of the live membership capacity.
The existing state-file size limit still applies when saving to disk.

The node applies the mode and updates the selection before acknowledging
the request. The state writer coalesces changes and consumes the last
snapshot on graceful shutdown. The process test creates 18 overrides,
removes one with `AUTO`, rejects a lower-case mode, excludes a live seed
and verifies the last update after restarting the control plane.

### Clear runtime overrides

`DELETE /v1/admin/p2p/overrides` clears runtime configuration and all API
peer-mode overrides, including entries for peers that have never joined.
Operator settings and operator peer modes remain in the YAML configuration.
The response uses the GET config view after selection and local information
have adopted the restored policy. The writer uses the roster mailbox order
to save the config reset and corresponding peer modes together. A peer PUT
ordered after the reset remains eligible for the next snapshot.

The loopback process test sets both kinds of overrides, verifies the restored
operator mode immediately, issues a later PUT and restarts the server. It
asserts that the later PUT survives and the old unknown peer override is
gone.

```sh
cargo test --locked --offline -p nanofaas-control-plane \
  --features p2p-membership-preview --test p2p_membership_process \
  admin_overrides_delete_restores_operator_config_and_survives_restart
```

### Isolation and reentry

The private membership owner serializes the internal isolation transition.
It cancels existing connection readers, scheduled sends and outstanding
application work while keeping the listener bound. Peers detect the loss through normal failure detection. Reentry keeps the node ID, bound
address and handlers. It publishes a new incarnation and readmits peers
before invoking them.

Two local TCP tests cover a partially read frame from an older connection
and an outstanding request that fails before its deadline. The latter
waits for failure detection, exercises the same client after reentry, and
verifies silent shutdown from isolation.

```sh
cargo test --locked --offline -p nanofaas-control-plane \
  --features p2p-membership-preview --lib p2p_isolation_
```

When the Rust route exposes participation changes,
participation must be reflected in the administrative roster, and local
information must report the inactive state of enabled categories while
isolated or left. These HTTP contracts are outside the internal tests above.

### Voluntary departure

The private membership owner sends a bounded departure announcement before
closing the listener. Reactivation reuses the saved bind address. An address
collision leaves the owner in `LEFT` and the operator can retry. Remote peers
retain their departure record through the normal membership timeout before
admitting the node again.

A direct transition from isolation to `LEFT` drives a fresh join in the same
membership loop before sending `LEAVING`. Likewise the transition from
`LEFT` to isolation passes through the join first. The listener and its
channels have a single lifetime.

The loopback tests verify notification ahead of failure detection, recovery
after an occupied port, client and handler reuse, and the order of `SYNC`
and `LEAVING` on the wire.

```sh
cargo test --locked --offline -p nanofaas-control-plane \
  --features p2p-membership-preview --lib p2p_left_
```

## Membership state and restart

Set `nanofaas.p2p.state-file` to persist membership identity and peer hints
in the existing Java YAML layout. The application node ID wins over a saved
identity. Application seeds, file seeds and remembered addresses are merged
in that order. Unconfirmed hints remain eligible for ten minutes. The
private preview uses `serde-saphyr` to read and write this format. Its
dependency graph excludes Kubernetes, and the core build excludes the
preview's YAML dependency.

A single writer coalesces snapshots and persists changed membership at a
five-second interval and during shutdown. The writer uses the existing
atomic file replacement and preserves operator configuration, coordinates
and overrides. Startup without the master switch leaves the file untouched.

Compile `PeerStateRestartProbe.java` with the other Java fixtures above.
The restart check verifies the disabled path, a stable generated identity,
and a second startup that joins the same Java seed using the stored peer
address. It supplies a seed argument only on the first startup.

```sh
cargo build --locked --offline -p nanofaas-control-plane --no-default-features \
  --features p2p-membership-preview
binary="${CARGO_TARGET_DIR:-target}/debug/nanofaas-control-plane"
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec python3 -B tools/java-oracles/p2p-membership/check_binary_restart.py "$1" "$2"' \
  sh "$binary" "$NANOFAAS_JAVA_MEMBERSHIP_PROBE_CLASSPATH"
```

The x86-64 Linux release with state persistence weighed 9,632,856 bytes
(SHA-256 `f6f5e0abea4a44f36fad65567b818b7d66afa5f2b56e3205e1681a6f3467258a`).
The largest observed Rust `VmHWM` before shutdown in the restart smoke
with one loopback Java seed was 7,476 KiB.

## Application request from Rust to Java

The private application client shares the membership listener and outbound
tasks. At most four requests can retain data across admission, send and
response. The membership task resolves the recipient and completes a
response only for the corresponding request and current confirmed member.
The client is ready for composition with peer polling.

Compile the probe against the pinned production `PeerCluster` classpath
defined above.

```sh
probe_dir=$(mktemp -d)
trap 'rm -rf -- "$probe_dir"' EXIT
javac -encoding UTF-8 -cp "$NANOFAAS_JAVA_MEMBERSHIP_PROBE_CLASSPATH" \
  -d "$probe_dir" tools/java-oracles/p2p-membership/PeerApplicationReplyProbe.java
NANOFAAS_JAVA_APPLICATION_REPLY_CLASSPATH="$probe_dir:$NANOFAAS_JAVA_MEMBERSHIP_PROBE_CLASSPATH" \
  cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib rust_request_is_answered_by_the_original_java_peer -- --ignored
```

The check starts one local Java peer and one local Rust peer. The Java
handler echoes the payload through the original ScalaCube request lifecycle.
The regular Rust tests cover two Rust endpoints, bounded admission,
cancellation, timeout, membership replacement and shutdown.

With the outbound request support compiled, the private x86-64 Linux
release weighed 10,101,320 bytes (SHA-256
`eee9f0ba0f6831f2d7fa9c121dd973c02fd1966d8ccb6fcf8a065d31bcc5d4ac`).

## Administrative participation state

The process test starts two Rust peers on loopback. It checks access gating,
request validation, inactive roster and information projections during
isolation, voluntary departure and rejoin.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features p2p-membership-preview --test p2p_membership_process \
  participation_state_route_orders_projections_departure_and_rejoin
```

## Public release recipe

```sh
cargo run --locked --offline -p xtask -- recipe validate --recipe recipes/p2p-discovery.yaml
cargo run --locked --offline -p xtask -- recipe assemble \
  --recipe recipes/p2p-discovery.yaml --output artifacts/p2p-discovery
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features p2p-discovery --test m3_openapi_composition --test openapi_routes \
  --test p2p_membership_process
```

The Linux x86-64 release from `2d79789` weighs 10,887,960 bytes. SHA-256
`7c0658919c22bc19a37e34d0cacf229864ee1eca6b6921e82d3fdb59139f4bc1`.
The artifact manifest lists only `p2p-discovery`. Compared to the core,
its served OpenAPI adds nine operations across seven paths. The artifact
probe exercised activation, rebind conflict and reentry on loopback.
The largest RSS observed so far in the single-node startup probe was
6,744 KiB for the P2P binary and 5,316 KiB for the core. These are startup
and HTTP smoke measurements before membership traffic at scale.

The dependency check confirms that the public feature resolves the same
normal and build package graph as the private membership preview on Linux.
The shared YAML parser is limited to P2P and the existing Kubernetes and
offload preview users. A renamed dependency in a generated Cargo fixture
verifies rejection when the parser enters a core build. The check covered
1,253 feature profiles on `x86_64-unknown-linux-gnu`. The source check passed
its ten declared rules and reported 8,598 unresolved references outside its
verified rule coverage. See the [architecture verification scope](../../../docs/architecture/README.md) for what source
checks cover.
