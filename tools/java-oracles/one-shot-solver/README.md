# Local one-shot solver reference cases

`results.json` is the frozen 80-case reference from NanoFaaS commit
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` under
`platform/modules/offload/src/test/resources/one-shot/reference/local-problems.json`.
Its SHA-256 is `e446a718edcf2c2ebfe51bebabc135af39fa33fb013663275abdbba729933be7`.
The original Java solver and the port both check status, every flow and
replica decision and objective within the upstream tolerance of `1e-9`.
In Java, `EpochCoordinator` solves the initial replica plan, and
`OneShotAuctionEngine` uses restricted LSP to check fixed flow commitments.

From the Rust repository root, with `JAVA_REPO` pointing to the Java checkout, JDK
25 and a classpath with Jackson core and databind 3.1.8 and annotations 2.21:

```sh
sh tools/java-oracles/one-shot-solver/run.sh "$JACKSON_CLASSPATH"
cargo test --locked --offline --no-default-features --features async-queue -p nanofaas-control-plane --lib offload_solver
sh scripts/check_architecture.sh
```

DeepSeek implemented the candidate through the configured remote Claude
launcher with effort `xhigh`. The independent review consolidated duplicate
statuses, kept the Java work and byte limits, and switched solver allocations
to fallible reservations. One solve owns all temporary state. LSP takes the
same deterministic decisions on ties, using a flat choice table and one curve
record per replica count. Restricted LSP computes replica counts for fixed
flows. Neither solver reaches the catalog, a provider or the network.

Additional Rust tests exercise the exact resource-limit boundaries,
reservation failure and deadlines in the calculation and at publication.
The source rule also rejects a deliberate dependency on capacity under
`cfg(test)`. The solver remains test-only while the epoch path is assembled.
