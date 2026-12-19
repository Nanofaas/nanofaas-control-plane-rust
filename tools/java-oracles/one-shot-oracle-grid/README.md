# Oracle weighted load and the one-shot grid

The probe exercises the original Java `OracleForecastStore` and `FlowUnits`
from NanoFaaS commit `8a681ff4a83badd28f8350f68f227737e8cb5ce8` with `q = 0.1`.
The store finds full coverage in every case. The base case returns four
units. Splitting a constant 0.1 load or combining equal windows at 0.1
and 0.7 produces a small rounding error, so Java rejects both exact loads.
The genuinely off-grid mean of 0.15 is also rejected.
[Upstream issue #323](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/323)

From the Rust repository root, with `JAVA_REPO` pointing to the Java checkout and
JDK 25 on `PATH`:

```sh
sh tools/java-oracles/one-shot-oracle-grid/run.sh \
  | diff -u tools/java-oracles/one-shot-oracle-grid/java.tsv -
cargo test --locked --offline --no-default-features --features async-queue -p nanofaas-control-plane --lib oracle_grid
cargo test --locked --offline --no-default-features --features async-queue -p nanofaas-control-plane --lib forecast_oracle
```

The Rust planning component consumes each covered, clipped Oracle segment
from the same immutable trace. It multiplies the row's decimal coefficient
by the exact interval length in nanoseconds and divides the total weighted
load by the weighted quantum. A nonzero remainder still rejects the plan.
The accumulator uses about 11 KiB of scratch space independent of trace
length and introduces no dependencies. The regular forecast retains its
existing numeric result. A test exercises the store and exact converter
together, including a one-nanosecond gap and a stale trace. The epoch worker
still needs to call this component in the running offload module.
