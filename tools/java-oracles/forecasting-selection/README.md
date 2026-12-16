# Forecasting runtime selection

The probe calls the original Java `ForecastingRuntimeConfigExtension` at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with 16 history windows and without
the WASM provider. It records patch inputs and exact validation errors.
Jackson binds decimal patch values to Java doubles, so a decimal rounded
exactly to seven passes the same check as `7.0`.

Run from the Rust checkout with JDK 25 on PATH and `JAVA_REPO` pointing to the Java checkout.
Set `JAVA_ORACLE_CLASSPATH` to paths for Jackson Core and Databind 3.1.8,
Jackson Annotations 2.21, SLF4J API 2.0.20 and Spring Boot 4.2.0.

```sh
set -eu
result=$(mktemp)
trap 'rm -f "$result"' EXIT
sh tools/java-oracles/forecasting-selection/run.sh > "$result"
diff -u tools/java-oracles/forecasting-selection/results.tsv "$result"
```

The Rust test sends each recorded patch to the admin router and compares the
status and error messages. It also checks that invalid patches preserve the
global revision and that a valid patch uses the forecasting metric label.

```sh
cargo test --locked --no-default-features --features async-queue,forecasting,runtime-config   -p nanofaas-control-plane --test runtime_config
```
