# Duplicate RPS targets in the internal autoscaler

The resolver accepts two internal `rps` targets for a DEPLOYMENT function.
The Java calculator and reader return different desired replica counts when
the only change is the target order. Reading the identical cumulative
counter for the second target consumes a sample already used by the first.
[Java issue #321](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/321)

Rust gives the calculation one detached observation per metric type and
applies every configured target to that observation. The caller owns sampling
and dispatch history. Both orders in the regression recommend ten replicas.

Run from the Rust checkout with JDK 25 on PATH and `JAVA_REPO` pointing to the Java checkout.
Set `JAVA_ORACLE_CLASSPATH` to paths for Jakarta Validation API 3.1.1, Spring
Boot 4.2.0, SLF4J API 2.0.20 and Jackson Annotations 2.21.

```sh
set -eu
result=$(mktemp)
trap 'rm -f "$result"' EXIT
sh tools/java-oracles/autoscaler-duplicate-rps/run.sh > "$result"
diff -u tools/java-oracles/autoscaler-duplicate-rps/results.tsv "$result"
cargo test --locked --no-default-features --features async-queue -p nanofaas-control-plane --lib scaling_decision
```
