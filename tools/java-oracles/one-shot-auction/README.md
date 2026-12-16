# Local one-shot auction calculations

The buyer step ranks compatible offers by utility, forms aggregate or unit
bids, and requests spare memory when the load remains uncovered. The
seller's memory-only step reserves replicas in proportion to the number
of requests. It has no ready grant or traffic to publish. NanoFaaS Java's
`EpochCoordinator` calls the buyer step in each auction round. The seller
uses the memory allocation only when closing a round without traffic bids.

The probes compile the original auction and solver classes at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with JDK 25 from the checkout
identified by `JAVA_REPO`. Run from the Rust repository root:

```sh
sh tools/java-oracles/one-shot-auction/run.sh bids | diff -u tools/java-oracles/one-shot-auction/bids.tsv -
sh tools/java-oracles/one-shot-auction/run.sh memory | diff -u tools/java-oracles/one-shot-auction/memory.tsv -
sh tools/java-oracles/one-shot-auction/run.sh seller | diff -u tools/java-oracles/one-shot-auction/seller.tsv -
sh tools/java-oracles/one-shot-auction/run.sh flows | diff -u tools/java-oracles/one-shot-auction/flows.tsv -
cargo test --locked --offline --no-default-features --features forecasting,runtime-config -p nanofaas-control-plane --lib offload_
sh scripts/check_architecture.sh
```

The Rust tests check exact bid prices and order, UTF-16 tie breaks, memory
requests, resource bounds and the reference outcomes. Rust uses bounded
integer arithmetic for proportional memory and checks replica-count limits
before accepting an allocation. Both calculations are compiled only in
tests while the stateful auction and peer exchange are pending.

The seller-round probe checks memory reservation without a traffic grant,
price ordering, duplicate and old rounds, the SHA-256 assignment identity,
reduced readiness and a deadline during replica recomputation. Rust keeps
accepted bids and commitments in one owner. It stages both replica and
price changes until the restricted solve succeeds. The separate
source rule exercises an intentionally forbidden invocation edge through a
`cfg(test)` fixture.

The three-node probe exercises the original Java solver, seller ledger and
buyer transitions in a single process. Four provisional units become three
confirmed units after the seller with fewer ready replicas reduces its
promise. The Rust test delivers typed messages among three independent
auction states, checks rejection of duplicates and incompatible identities,
and compares local, confirmed peer and residual cloud demand with Java.
Cloud dispatch, peer transport and physical replica activation remain pending.
