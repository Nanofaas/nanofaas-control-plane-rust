# Original Java static/adaptive calculation oracle

42 sequential observations execute fourteen unchanged production classes from
baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`:

- `StaticPerPodConcurrencyController`
- `AdaptivePerPodConcurrencyController`
- `AdaptiveConcurrencyState`
- the model records/enums they read: `FunctionSpec`, `ScalingConfig`,
  `ConcurrencyControlConfig`, `ConcurrencyControlMode`, `ScalingMetric`,
  `ScalingStrategy`, `ExecutionMode`, `RuntimeMode`, `ResourceSpec`,
  `ResourceQuantity`, `OffloadPolicy`

The driver calls the actual production methods. It covers static no-scaling,
null-control, mode-mismatch, missing target, replica floor 1, configured
ceiling, zero/negative replicas, zero/negative targets and zero/negative
configured concurrency. Adaptive cases cover first reading, exact up/down
cooldown edges (`29999`/`30000`, `59999`/`60000`), drifting baseline near the
0.5 threshold, invalid-delta re-baselining, min/max target updates, configured
ceiling, zero/negative replicas, zero configured concurrency, mode mismatch,
function independence, reset after removal, and the empty first reading.

Scope and dependencies are declared in `provenance.json`:

- 14 unchanged production classes, SHA-256 recorded and rechecked through
  `git show`.
- 1 stand-in: `fixtures/com/fasterxml/jackson/annotation/JsonIgnore.java`,
  needed only to compile the unchanged `ResourceSpec`; no runtime behavior.
- 1 external binary JAR: `jakarta.validation-api-3.1.1.jar`, needed only for
  the unchanged model annotations.
- No Spring context, Micrometer, timers, provider, queue, HTTP or Rust
  implementation participates.

The original probe generation produced `results.tsv` and `provenance.json`. `run.py` replays in
a fresh directory, validates source/driver/fixture/JAR hashes, compiles with an
empty sourcepath, runs the driver, and requires byte-identical output.

```sh
python3 -I tools/java-oracles/concurrency-calculations/run.py \
  --java-repo "$JAVA_REPO" \
  --jdk /home/michele/projects/.toolchains/temurin-25.0.5.1+2/jdk-25.0.5.1+2 \
  --jakarta-jar .local/java-probes/jakarta.validation-api-3.1.1.jar \
  --output /tmp/nanofaas-concurrency-calculations-replay
```

Observed fresh replay: `{"observations": 42, "sha256":
"d988ceced7d436549fefb7bb3c386e728a53219c0696afc47ed90170373e6dba"}`.
The output path must not already exist. The Java checkout is read-only.

This is a finite calculation oracle, not a governor, timer, provider or HTTP
integration proof. Nonfinite inputs are not exercised here.
