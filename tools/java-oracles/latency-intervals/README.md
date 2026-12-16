# Original Java latency intervals

Thirteen sequential observations execute one unchanged `LatencyIntervals` class
from baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. The driver is placed in
the original package to access package-private methods. There are no stand-ins,
external JARs, real Micrometer timers, Spring context or runtime integration.

The first sample returns zero. Later intervals use differences in cumulative
count/total and wall-clock milliseconds. A nonpositive count, total or time delta
returns zero **but still replaces the baseline**. Following samples therefore
compare against that latest observation, not the last nonzero interval. Cases
cover no completions, zero total delta, clock rollback, counter reset, function
isolation, removal and a fresh baseline after re-registration.

This records source behavior; it does not prescribe timer accumulation (D20),
prove concurrent lifecycle behavior or claim the Rust governor is implemented.

## Replay

```sh
python3 -I tools/java-oracles/latency-intervals/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk \
  --output /tmp/nanofaas-latency-intervals-replay
```

Use a new output directory. The runner extracts pinned source using `git show`,
checks SHA-256 for source/driver/fixture, compiles with an empty sourcepath and
requires byte-identical results. Measured locally with Temurin 25.0.5.1+2.
The original checkout is read-only throughout.
