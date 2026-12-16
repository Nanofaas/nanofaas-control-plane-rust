# Offload one-shot flow units

`run.sh` compiles the original `FlowUnits` from Java baseline
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with a small probe. The TSV records
three input `double` bit patterns and the Oracle flag. The result is either
an error message or the discrete units and both output bit patterns.

From the Rust repository root, with `JAVA_REPO` pointing to the Java checkout, JDK
25 and the pinned Rust toolchain on `PATH`:

```sh
sh tools/java-oracles/one-shot-flow-units/run.sh | diff -u tools/java-oracles/one-shot-flow-units/results.tsv -
cargo test --locked --offline --no-default-features --features async-queue -p nanofaas-control-plane --lib flow_units
sh scripts/check_architecture.sh
```

The fixture checks the decimal grid, HALF_UP midpoints, signed residuals,
strict Oracle alignment, decimal ties in the inputs, the exact integer limit,
subnormals, invalid values and finite demand. The Rust converter uses bounded
integer arithmetic over shortest decimal coefficients and standard floating-point
formatting and parsing. It has no Cargo dependencies and is compiled only in
tests while the epoch builder is pending. The source check also rejects visible
edges from this module to the application, including an intentional fixture
under `cfg(test)`.
