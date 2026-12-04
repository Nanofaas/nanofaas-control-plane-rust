# Autoscaler metric targets

The autoscaler reads metric targets using Java's `Double.parseDouble`.
The fixture records eight raw binary64 results around ties, subnormals,
overflow and signed zero. Regenerate it with JDK 25 from the repository root.

```sh
result=$(mktemp)
java tools/java-oracles/autoscaler-metric-targets/MetricTargets.java > "$result"
diff -u tools/java-oracles/autoscaler-metric-targets/results.tsv "$result"
rm "$result"
cargo test --locked --no-default-features --features async-queue -p nanofaas-control-plane --lib scaling_decision
```

DeepSeek implemented the candidate replica calculation. Independent review
found that the candidate rounded a positive subnormal to zero. The Rust
implementation now rounds after computing the final binary exponent. A separate
local differential test matched the raw JDK bits on 2,013 decimal and
hexadecimal inputs.
