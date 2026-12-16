# Original workload metric exporter observations

This probe executes **four unchanged pinned production sources**, with no
replacement production classes: `WorkloadMetricNames`, `WorkloadMetricsSource`,
`WorkloadMetricsBinder` and `MetricsProfileConfiguration`. The driver supplies a
mutable workload-source SPI fixture and uses the real Micrometer 1.18.0 /
Prometheus client 1.10.0 registry selected by Spring Boot 4.2.0's BOM.
Spring 7.1.0 provides the annotation types; no Spring context is started.

Fifteen scrapes cover BASIC/ADVANCED/SOAK crossed with registration (including
an idempotent second registration), source updates, removal, re-registration
and escaped function labels. In particular:

- `function_inFlight` retains its camel case in Prometheus text.
- `function_effective_concurrency` is denied in BASIC, exported in ADVANCED/SOAK.
- The original profile-info gauge's exported name is `nanofaas_metrics_profile`,
  despite its raw Micrometer name ending in `_info`.
- Workload gauges update through the source and disappear on binder removal;
  re-registration restores them. Quotes, backslashes, newlines and Unicode
  labels have recorded exporter output.
- Counter fixtures keep `_total` and `function`/`path` tags; the scheduler-active
  fixture keeps `strategy`. These registrations mirror source names but **do
  not execute the original Metrics or SchedulerConfiguration classes**.
  Binder removal only owns the workload gauges, so these independent counter
  fixtures remain registered. This says nothing about Metrics.removeFunction.

No scheduler/capacity state, concurrency race, HTTP server, timer/histogram,
Spring wiring or native parity is exercised. This is an exporter/component
oracle, not a full application test or measurement of Java's footprint.

`provenance.json` records the baseline, unchanged-source hashes, driver/result
hashes and official dependency URLs/hashes. JARs and original project sources
are not vendored. `results.tsv` contains profile, phase and base64-encoded scrape.
The driver itself is the only authored Java implementation here.

## Reproduction

Use JDK 25; the recorded run used Temurin 25.0.5.1+2. The runner caps compiler
heap at 128 MiB, runtime heap at 32 MiB and active processors at two. Supply a
new output directory and either a dependency cache or explicit download:

```sh
python3 tools/java-oracles/queue-metrics-export/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk25 \
  --output /tmp/queue-export-replay --download
```

For this workspace's existing cache, replace `--download` with
`--dependency-cache .local/java-probes/queue-metrics-export`. The runner reads
pinned sources via `git show`, verifies every required JAR, compiles locally
with an empty source search path, and compares all 15 scrapes byte-for-byte.
