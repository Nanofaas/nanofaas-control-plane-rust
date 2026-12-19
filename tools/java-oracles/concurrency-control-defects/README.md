# Original concurrency-control defect scenarios

Thirteen component scenarios execute the actual original resolver, governor and
controllers from baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. The source
inventory contains 43 unchanged production classes and ten hashed binary JARs.
The driver calls `ConcurrencyGovernor.governLoop()` directly; it does not copy
the switch, bounds calculations or allocation algorithm.

## Findings

1. A non-null concurrency-control block with null mode survives EXTERNAL/LOCAL
   resolution. If it precedes a healthy function in the catalog fixture, the
   governor's outer catch receives an NPE and the later healthy function gets no
   capacity update. Reversing the order updates the healthy function first;
   changing the same bad function's mode to FIXED allows both updates.
2. A controller floor 10 with function concurrency 4 survives resolution and
   reaches `Math.clamp` with minimum above maximum. BUDGETED fails at the shared
   allocation boundary, so another valid BUDGETED function also receives no
   update. STATIC functions processed before that allocation still update.
   SOJOURN with an explicit incompatible maximum fails inside its per-function
   guard, so a later healthy STATIC function still updates. Valid BUDGETED and
   SOJOURN controls succeed.

DEPLOYMENT normalization and EXTERNAL preservation are exercised separately.
The exact scenario assertions and results are in the driver and `results.txt`.
The source exception wording is recorded with Temurin 25.0.5.1+2.

Java issues: [null mode #296](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/296),
[incompatible bounds #297](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/297).

## Explicit scope

Four collaborator fixtures provide catalog order, record capacity updates,
supply zero workload values and return observation snapshots. Three SLF4J
stand-ins record production log calls; one Jackson JsonIgnore annotation is a
compile-time stand-in. SimpleMeterRegistry is real, with no scrape. Replica
control is null, and even resolved DEPLOYMENT specs are wrapped as non-managed
registrations. Clock input is InstantSource.system; no periodic thread starts.

No HTTP, Spring context, Bean Validation engine, PATCH, scheduler lifecycle,
queue, actual timer recording or deployment-provider integration is executed.
Acceptance here means the real resolver accepts the configuration. The source
model/update declarations were reviewed separately, but this is not an
end-to-end registration test. Generation replacement races are not exercised.

The original agent run was independently extracted/recompiled into a fresh
root directory and produced byte-identical output. The published runner was
then replayed in another new directory. No Rust fix or compatibility choice is
implemented by this oracle.

## Replay

```sh
python3 -I tools/java-oracles/concurrency-control-defects/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk25 \
  --dependency-cache /path/to/java-probes \
  --output /tmp/nanofaas-control-defects-replay
```

The output directory must be new. Dependencies use the relative paths and exact
hashes in `provenance.json` (Micrometer 1.18, HdrHistogram 2.2.2, Spring 7.1,
Boot 4.2, Jakarta Validation API 3.1.1). The runner fetches pinned source only
through local `git show`, validates every input, uses an empty javac sourcepath
and requires byte-identical results. It does not modify the Java checkout or
use the agent's extractor/runner helpers.
