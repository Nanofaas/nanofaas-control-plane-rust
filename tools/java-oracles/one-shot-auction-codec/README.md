# Java one-shot auction wire fixtures

These fixtures exercise the original Java `AuctionCodec` in NanoFaaS commit
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. They cover all seven batch
phases, the logical V2 envelope, their nullable message slots and the
64-bit flow quantities carried in a bid. The codec emits full-precision
ISO timestamps. The decoder also accepts numeric epoch seconds with a
fractional part.

From the Rust repository root, with `JAVA_REPO` pointing to the Java checkout,
JDK 25 and a classpath containing Jackson core and databind 3.1.8 and
annotations 2.21:

```sh
sh tools/java-oracles/one-shot-auction-codec/run.sh "$JACKSON_CLASSPATH" inspect \
  | diff -u tools/java-oracles/one-shot-auction-codec/results.tsv -
```

The `inspect` cases verify strict decoding of fields, phases, price types
and null payload slots. Rust tests consume these fixtures and compare
the re-encoded JSON value, including exact nanosecond instants and the
sign bit of a negative-zero price. The tests also exercise the 1 MiB
and 1,000 message limits. The receipt and auction state are exercised
together in a separate test described below.

```sh
cargo test --locked --no-default-features --features forecasting,runtime-config \
  -p nanofaas-control-plane --lib offload_auction_codec
```

The codec and its state adapter are currently compiled in Rust unit tests.
The fixture test verifies JSON values for messages emitted by the pinned
Java probe. It does not exercise network transport. The caller
must authenticate the sender and verify the peer incarnation, session,
phase and window before applying an accepted batch, and use the original
bytes when checking retransmissions. The phase adapter delivers only
offers, bids and grants. READY and READY_ACK are validated as wire records
and belong to the separate actuation exchange. Rust uses the timestamp range of
Jiff, as in the one-shot settings parser. The existing auction state
source rule checks dependency direction from the state, including named
references in Rust test modules. The codec's full set of outgoing
dependencies is covered by code review.


## Ricezione dei round

```sh
cargo test --locked --no-default-features --features forecasting,runtime-config \
  -p nanofaas-control-plane --lib offload_round
```

The tests send byte-identical and conflicting retransmissions through
the Rust inbox, exercise V1/V2 session fencing, peer incarnation,
clock/activation evidence, queue saturation and round advancement.
One test verifies that two receipts for one bid deliver it only once
and that the real auction solver reserves the expected replicas.
The inbox keeps digests for the current round and adjacent rounds,
with at most four stored phases per peer and round. The batch queue
releases capacity on delivery, round advancement or close. A closed
epoch retains digests so its owner can acknowledge valid retries
without retaining queued batches. Transport, phase barriers and the
selection of the active or last closed epoch are outside this test
checkpoint.
