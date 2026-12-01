# Effective configuration and ownership metrics

The M1 executable accepts `--dump-config` alongside its normal startup arguments.
It validates the effective configuration and prints JSON before creating runtime
state or binding either listener. `--experimental-in-memory` remains required;
unsupported configuration inputs still fail. This is diagnostic output, not a
configuration-file format accepted on startup.

`GET /actuator/prometheus` is exposed only on the management listener. The
`--metrics-profile basic` default exports `execution_store_size` (retained terminal
outcomes) and `execution_in_flight_records` (live executions). The explicit `soak`
profile adds `invocation_execution_reservations`,
`invocation_canonical_input_bytes`, and `execution_waiters_retained`, taken from
the actual admission counters. Input bytes follow the admission accounting policy;
they do not measure heap allocations or process RSS. All gauges are aggregate;
there are no unbounded function-name labels, JVM metrics, or fabricated counters.

Five local integration tests in `crates/control-plane/tests/observability.rs`
passed: dumping with both requested ports occupied, startup validation, management
route isolation/basic profile, real upstream-gated invocation counters before
and after completion, and a scrape that observes expired retention without
performing cleanup itself. These tests establish instrumentation behavior, not memory
footprint or complete lifecycle correctness.

```bash
cargo test -p nanofaas-control-plane --locked --test observability
cargo run -p nanofaas-control-plane --locked -- \
  --experimental-in-memory --metrics-profile soak --dump-config
```

Java metric definitions are pinned in the contract source manifest through
`SoakMetricsConfiguration.java` and `ExecutionStore.java`.
