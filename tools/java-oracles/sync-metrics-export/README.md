# Sync queue metric lifecycle oracle

Six scrapes execute two unchanged Java sources from baseline
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`: `SyncQueueMetrics` and
`SyncQueueRejectReason`. They use real Micrometer 1.18.0 / Prometheus 1.10.0
with 15 official, hash-checked binary JARs already used by the
[queue exporter oracle](../queue-metrics-export/README.md).
There are no replacement production classes or new server dependencies.

The driver supplies constant depth readers through the production constructor's
SPI. It exercises registration with zero counters; admission and all three
rejection reasons; repeated registration updating capacity without resetting
counters; removal; late events after removal; registration with reset counters;
and quote/backslash/newline/Unicode escaping. The global depth series uses an
empty function tag and survives removal of a named function.

This executes the original sync metric lifecycle and counters, unlike the general
queue oracle's driver-owned counter fixtures. It does not execute Spring
configuration, gateway/HTTP, concurrent operations or a native implementation.
The global **capacity** gauge is registered by `SyncQueueConfiguration` and is
not part of this probe. No metrics-profile filtering is applied here.

Reproduce locally from the Rust repository root, with an existing JDK 25 and
these cached official JARs. The output directory must not exist:

```sh
python3 tools/java-oracles/sync-metrics-export/run.py \
  --java-repo "$JAVA_REPO" \
  --jdk /path/to/jdk-25 \
  --dependency-cache /path/to/queue-metrics-jars \
  --output /tmp/nanofaas-sync-metrics-replay
```

The runner verifies source, driver, results and every JAR hash, compiles with
128 MiB / two processors, runs with 32 MiB / two processors, and compares all six
scrapes byte-for-byte. It performs no downloads. `provenance.json` records official
JAR URLs and hashes. The original Java sources are extracted into the output
directory and are not vendored or edited.
