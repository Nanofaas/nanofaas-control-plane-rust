# SLO / SOJOURN / properties oracle

Bounded original-Java reference for the remaining concurrency-control runtime
integration. Baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

This bundle is **oracle preparation only**. It does not change the Java
source, the Rust source or the governor runtime. It makes
no full Spring application, provider, HTTP, timer, capacity or deployment
claim.

## Contents

- `sources.txt` — 20 unchanged production classes, with Java-repo path and
  expected SHA-256.
- `SloSojournProbe.java` — calls the unchanged `SloDemandEstimator` and
  `SojournConcurrencyController`. It reads the SLO estimator's private
  `limits`, `bestLatencyMs` and `bestThroughputRps` maps through reflection so
  growth-only knee updates and decay are visible directly. No production
  source is modified.
- `PropertiesProbe.java` — binds the unchanged
  `ConcurrencyControlProperties` with the actual Spring Boot `Binder` over a
  `MapConfigurationPropertySource`. No application context.
- `fixtures/.../JsonIgnore.java` — annotation stand-in required only to compile
  unchanged `ResourceSpec`.
- `results.tsv` — 83 byte-stable rows: 36 SLO rows (including grant/remove
  control rows), 19 SOJOURN rows (including one remove), 28 properties rows.
- `provenance.json` — baseline, source/driver/stand-in/JAR hashes, result hash,
  observed host CPU count, and scope.
- `run.py` — fresh replay tool.

## Cases

SLO: first `inFlight+1` initialization; inside/at/low/mid gradient; growth-only
knee update (a shrink does not update extremes); 1% decay across two growth
ticks; zero throughput and zero target; actual `recordGrant` feedback;
min/max/configured-ceiling bounds; weight; per-function isolation and removal.

SOJOURN: first empty sample; queue pressure at 69/100 and 70/100; no-completion
pressure growth; no-pressure idle; predicted throughput; target-met drain
horizon 5 s, outside-target 2.5 s and minimum 1 s; changed configured ceiling;
per-function isolation and removal.

Properties: absent, positive, zero, negative, blank, whitespace, sign, hex,
range overflow and type-invalid inputs for each of the three properties. Blank
binds to null and uses the accessor default; whitespace throws
`BindException`; sign and hex are accepted; overflow and type-invalid throw
`BindException`. The CPU-derived `totalBudget` default is checked as
`formula_ok=true` at runtime; the host count is written to `host.txt` and
`provenance.json`, not embedded in the expected rows.

## Replay

```sh
python3 -I run.py \
  --java-repo /path/to/nanofaas \
  --jdk /path/to/jdk-25 \
  --dependency-cache /path/to/java-probes \
  --output .local/m3-slo-sojourn-oracle/replay-<new>
```

`run.py` requires a new output directory, verifies every original source,
driver, stand-in and cached JAR hash, compiles with an empty sourcepath, and
requires byte-identical `results.tsv`. It writes the property run's stderr to
`host.txt` so `availableProcessors` is captured. Current result:
`83` observations, SHA-256
`3e526079b093daa8b3fead92f1294596263fa126dd848c8feb096d264a673b43`.

## Limits

- SLO and SOJOURN are exercised as isolated calculations; no governor loop,
  allocator integration, lifecycle, timer authority or provider replicas.
- The fake metrics/capacity fixture and `SimpleMeterRegistry` are test
  collaborators, not production integration.
- Binder rows use a synthetic property source, not YAML/environment loading or
  a Spring application.
- Bounds are valid (`floor <= configured ceiling`). D22's corrected
  floor-above-configured-ceiling cases belong to later native tests; issue 297
  evidence remains in `tools/java-oracles/concurrency-control-defects`.
- D21's omitted-mode FIXED selection is not covered here.
- The SLO private-state reflection is oracle-only; it is not a proposed
  production API.
