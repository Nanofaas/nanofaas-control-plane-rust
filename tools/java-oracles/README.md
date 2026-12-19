# Optional Java differential oracles

For probes that read Java sources, export `JAVA_REPO` from the Rust root.
Use the Java control-plane clone with the historical commits available.
The directory name and current branch are irrelevant for probes using
`git show` or `git archive`. For example, check the one-shot baseline with

```sh
export JAVA_REPO=/absolute/path/to/nanofaas-control-plane-java
git -C "$JAVA_REPO" rev-parse --verify '8a681ff4a83badd28f8350f68f227737e8cb5ce8^{commit}'
```

These tools generate test expectations from the pinned Java dependency versions.
They are not part of the Rust build or a runtime dependency. SDKs remain unchanged.

`CharsetCorpus.java` calls the actual Netty `ByteBuf.toString(Charset)` decoder.
It emits 4,503 deterministic cases for the seven D12 charsets: every individual
byte, all bytes in sequence, BOM/malformed Unicode boundaries, 512 fixed-seed
random sequences per Unicode charset and targeted UTF-8 surrogate-prefix cases.
The aliases are obtained from the JDK rather than guessed from web labels.

Use the JDK and two official Maven JARs identified by `charset-provenance.json`.
Put `netty-buffer-4.2.20.Final.jar` and `netty-common-4.2.20.Final.jar` in a temporary
directory (`/tmp/nanofaas-charset-oracle` in this example), then from the repo root:

```sh
javac -d /tmp/nanofaas-charset-oracle -cp '/tmp/nanofaas-charset-oracle/*' tools/java-oracles/CharsetCorpus.java
java -Xmx64m -cp '/tmp/nanofaas-charset-oracle/*:/tmp/nanofaas-charset-oracle' CharsetCorpus > /tmp/nanofaas-charset-oracle/text-charsets.json
cmp tests/contracts/text-charsets.json /tmp/nanofaas-charset-oracle/text-charsets.json
```

This is decoder-level evidence, not execution of the full Java control plane.
No claim of exhaustive Unicode equivalence follows from a finite corpus.

## Header conversion and encoding

`HeaderConversionProbe.java` executes Spring 7.1.0 `DefaultConversionService`
for repeated String/Integer values, empty values, hexadecimal prefixes,
whitespace and conversion failures. `HeaderEncodingProbe.java` executes the
Netty buffer operation used by `HttpHeadersEncoder` for outbound values. It
checks Latin-1 bytes and replacement of larger UTF-16 code units; it is not a
full Java HTTP-server integration test.

Use the binary artifacts recorded in `header-provenance.json` and the JDK/Netty
versions in `charset-provenance.json`. Compile each probe into the temporary
directory with `javac -sourcepath '' -d /tmp/nanofaas-charset-oracle -cp ...`, then
run the class with `java -cp ... HeaderConversionProbe` or `HeaderEncodingProbe`.
Include only binary JARs in the classpath. Source JARs are provenance/reference
material: putting them on javac's classpath can trigger unwanted implicit
compilation of their sources.

## Independent truncated UTF-8 prefixes

`CharsetPrefixProbe.java` checks additional prefixes absent from the committed
4,503-case corpus, using the same actual Netty/JDK decoder and binary classpath.
Run it with `eda0 edbf f09080 f48f e0a0 e080 f490 f080`. The first five yield one
U+FFFD each; the last three yield two U+FFFD each. Source and output hashes are
recorded in `charset-provenance.json`. The two truncated surrogate prefixes
`eda0` and `edbf` are also covered through real HTTP in `text_charset_review`.
The original corpus remains unchanged.

## Configuration binding and metric profiles

`EmptyBindingProbe.java` runs the actual Spring Boot 4.2.0 `Binder` against
three property classes from the pinned NanoFaaS checkout. Its 25 cases distinguish
empty, whitespace-only, zero, negative and positive values. Empty primitive
`long` inputs fail binding; the two nullable HTTP integer inputs normalize to
their defaults. The HTTP probe includes the `max-connections: 500` property
present in `application.yml`, so that the record is bound even when the tested
field is absent. Duration rows prepare the next configuration increment and do
not mean that canonical duration inputs are implemented in Rust.

`MetricsProfileProbe.java` checks the exact `String.trim()` and
`toUpperCase(Locale.ROOT)` operations used by Java before enum lookup. The six
cases cover ordinary whitespace, C0 controls, non-breaking/Unicode spaces and
Unicode uppercase mappings. Both probes' outputs and hashes are committed;
`configuration-provenance.json` identifies the official binary artifacts.

Place those six binary JARs in `/tmp/nanofaas-config-oracle`, then run with the
recorded JDK and the Java checkout at the pinned commit:

```sh
oracle_dir=/tmp/nanofaas-config-oracle
java_source="${JAVA_REPO:?Set JAVA_REPO}"
oracle_cp="$oracle_dir/spring-boot-4.2.0.jar:$oracle_dir/spring-core-7.1.0.jar:$oracle_dir/spring-beans-7.1.0.jar:$oracle_dir/spring-context-7.1.0.jar:$oracle_dir/spring-expression-7.1.0.jar:$oracle_dir/commons-logging-1.3.5.jar:$oracle_dir"
javac -sourcepath '' -d "$oracle_dir" -cp "$oracle_cp" \
  "$java_source/platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/config/ExecutionStoreProperties.java" \
  "$java_source/platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/InvocationCapacityProperties.java" \
  "$java_source/platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/config/HttpClientProperties.java" \
  tools/java-oracles/EmptyBindingProbe.java tools/java-oracles/MetricsProfileProbe.java
java -Xmx32m -cp "$oracle_cp" EmptyBindingProbe > "$oracle_dir/empty-binding-results.tsv"
java -Xmx32m -cp "$oracle_cp" MetricsProfileProbe > "$oracle_dir/metrics-profile-results.tsv"
cmp tools/java-oracles/empty-binding-results.tsv "$oracle_dir/empty-binding-results.tsv"
cmp tools/java-oracles/metrics-profile-results.tsv "$oracle_dir/metrics-profile-results.tsv"
```

This is binding through `MapConfigurationPropertySource`, not a full Java
server or a test of environment-property precedence. Rust process tests verify
its own environment and CLI precedence separately. The Java classes are compiled
only into the temporary oracle directory; the reference checkout and SDKs are
unchanged.

## Duration conversion

`DurationCorpus.java` calls the actual Spring Boot 4.2.0
`StringToDurationConverter` (and therefore the JDK `Duration.parse` it
delegates to) for 58 simple/ISO cases. It is converter-level evidence, not a
full Binder or a property-source precedence test. The committed
`duration-corpus.json` records the exact `{seconds,nanos}` results and the
`absent` result for an empty source; `duration-provenance.json` records the
binary artifact hashes, generator hash and case count.

Use the binary `spring-boot-4.2.0.jar` identified by
`duration-provenance.json` and the JDK recorded there. The class must be
compiled into the converter's package to reach the package-private converter.
Include only binary JARs in the classpath; source JARs are provenance/reference
material and must not be on javac's classpath. Compile with `-sourcepath ''` so
javac never implicitly compiles sources from the classpath:

```sh
oracle_dir=/tmp/nanofaas-duration-oracle
mkdir -p "$oracle_dir"
cp /path/to/spring-boot-4.2.0.jar /path/to/spring-core-7.1.0.jar \
  /path/to/commons-logging-1.3.5.jar "$oracle_dir"/
oracle_cp="$oracle_dir/spring-boot-4.2.0.jar:$oracle_dir/spring-core-7.1.0.jar:$oracle_dir/commons-logging-1.3.5.jar"
javac -sourcepath '' -d "$oracle_dir" -cp "$oracle_cp" \
  tools/java-oracles/DurationCorpus.java tools/java-oracles/DurationReviewCorpus.java
java -Xmx32m -cp "$oracle_cp:$oracle_dir" \
  org.springframework.boot.convert.DurationCorpus > "$oracle_dir/duration-corpus.json"
cmp tools/java-oracles/duration-corpus.json "$oracle_dir/duration-corpus.json"
```

The Java reference sources (`StringToDurationConverter.java`,
`DurationStyle.java`, `JdkDuration.java`) stay untracked and unchanged. Rust
unit tests consume the committed corpus and additionally cover the
source-specific store/retry normalization; real process tests check CLI,
environment and precedence behavior.

## Caffeine variable-expiry horizon

`ExpiryHorizonProbe.java` runs the actual Caffeine 3.3.1 caches with a
controlled `AtomicLong` ticker. It distinguishes variable expiration
(`Expiry.creating`, used for retained outcomes and idempotency bindings) from
fixed `expireAfterWrite` (used for in-flight executions). The committed
`expiry-horizon-results.tsv` confirms Caffeine's
`BoundedLocalCache.MAXIMUM_EXPIRY = Long.MAX_VALUE >> 1` cap for variable
expiry, while fixed expiry is not capped to that half-`long` horizon. It also
checks the JDK `Duration.toNanos()` boundary (`Long.MAX_VALUE` succeeds,
one nanosecond more throws). This is cache-expiration evidence, not a full
Java server or a benchmark.

Use the binary `caffeine-3.3.1.jar` identified by
`expiry-horizon-provenance.json`; include only binary JARs in the classpath:

```sh
oracle_dir=/tmp/nanofaas-caffeine-oracle
mkdir -p "$oracle_dir"
cp /path/to/caffeine-3.3.1.jar "$oracle_dir"/
javac -sourcepath '' -d "$oracle_dir" \
  -cp "$oracle_dir/caffeine-3.3.1.jar" \
  tools/java-oracles/ExpiryHorizonProbe.java
java -Xmx32m -cp "$oracle_dir/caffeine-3.3.1.jar:$oracle_dir" \
  ExpiryHorizonProbe > "$oracle_dir/expiry-horizon-results.tsv"
cmp tools/java-oracles/expiry-horizon-results.tsv "$oracle_dir/expiry-horizon-results.tsv"
```

The Rust core applies this single source-defined cap only to variable-expiry
retention. In-flight lifetimes keep the fixed-expiry behavior.

### Independent duration review corpus

`DurationReviewCorpus.java` accepts the strings from
`duration-review-inputs.json` as separate command-line arguments and calls the
same actual converter. Its 134-case output is `duration-review-corpus.json`;
this supplements the original 58 cases without modifying them. It covers
optional ISO components, signs, invalid ordering, fractions and overflow.
`duration-review-provenance.json` records hashes; the binary dependency hashes
are in `configuration-provenance.json`. Both corpora were reproduced byte for
byte and are checked by Rust unit tests. This is finite converter coverage,
not proof of every possible input or full Spring startup.

After compiling both generators with the classpath above, use Python to pass
inputs verbatim (including whitespace) without shell expansion:

```python
import json, os, subprocess
from pathlib import Path
root = Path("tools/java-oracles")
# Set this to the binary-only oracle_cp plus the javac output directory.
classpath = os.environ["DURATION_ORACLE_CLASSPATH"]
inputs = json.loads((root / "duration-review-inputs.json").read_text())
actual = subprocess.check_output([
    "java", "-Xmx32m", "-cp", classpath,
    "org.springframework.boot.convert.DurationReviewCorpus", *inputs,
])
assert actual == (root / "duration-review-corpus.json").read_bytes()
```

## Global rate limiter

`RateLimiterProbe.java` runs the actual pinned `RateLimiter` with a controlled
`AtomicLong` epoch-second clock and eight-thread contention. Its 16 output lines
cover initial admissions, a retrograde clock, raised limits within the same
window, fresh windows with zero and negative limits, and contended admissions
for two successive windows. It is class-level clock/contention evidence, not a
full Java HTTP server. `rate-limiter-provenance.json` records the pinned source
hash, generator/output hashes, JDK and the artifact reference; the binary JARs
are listed in `configuration-provenance.json`.

`RateLimiter.java` carries Spring annotations, so compile it with the binary
JARs from `configuration-provenance.json`. Use `-sourcepath ''` so javac never
implicitly compiles sources from the classpath:

```sh
oracle_dir=/tmp/nanofaas-rate-oracle
mkdir -p "$oracle_dir"
cp /path/to/spring-beans-7.1.0.jar /path/to/spring-context-7.1.0.jar \
  /path/to/spring-expression-7.1.0.jar /path/to/spring-boot-4.2.0.jar \
  /path/to/spring-core-7.1.0.jar /path/to/commons-logging-1.3.5.jar "$oracle_dir"/
oracle_cp="$oracle_dir/spring-beans-7.1.0.jar:$oracle_dir/spring-context-7.1.0.jar:$oracle_dir/spring-expression-7.1.0.jar:$oracle_dir/spring-boot-4.2.0.jar:$oracle_dir/spring-core-7.1.0.jar:$oracle_dir/commons-logging-1.3.5.jar"
javac -sourcepath '' -d "$oracle_dir" -cp "$oracle_cp" \
  "$JAVA_REPO"/platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/service/RateLimiter.java \
  tools/java-oracles/RateLimiterProbe.java
java -Xmx32m -cp "$oracle_cp:$oracle_dir" \
  it.unimib.datai.nanofaas.controlplane.service.RateLimiterProbe \
  > "$oracle_dir/rate-limiter-results.tsv"
cmp tools/java-oracles/rate-limiter-results.tsv "$oracle_dir/rate-limiter-results.tsv"
```

The Rust deterministic limiter tests reproduce this output byte for byte in
`tests/support/rate_clock_review.rs`. The probe does not exercise the Java HTTP
filter, controller or server.

## Function defaults binding

`FunctionDefaultsProbe.java` runs the actual Spring Boot 4.2.0 `Binder` against
the pinned `FunctionDefaults` record for the four `nanofaas.defaults` fields. Its
28 lines cover empty, whitespace-only, zero, negative, positive, hexadecimal and
`Integer.MAX_VALUE + 1` inputs. The executed Java record accepts zero and
negative values because it has no validation; empty and out-of-`int` inputs fail
binding. This is binding-level evidence, not a full Java server or environment
precedence. Under D13, Rust rejects nonpositive timeout/concurrency/queue-size
and negative max-retries at startup; zero retries remains valid. the accepted default values and explicit-request precedence match.
`function-defaults-provenance.json` records the pinned source, generator and
output hashes, the JDK and the artifact reference.

Use the binary JARs listed in `configuration-provenance.json` and the JDK
recorded there. Include only binary JARs in the classpath and compile with
`-sourcepath ''` so javac never implicitly compiles sources from the classpath:

```sh
oracle_dir=/tmp/nanofaas-defaults-oracle
mkdir -p "$oracle_dir"
cp /path/to/spring-boot-4.2.0.jar /path/to/spring-core-7.1.0.jar \
  /path/to/spring-beans-7.1.0.jar /path/to/spring-context-7.1.0.jar \
  /path/to/spring-expression-7.1.0.jar /path/to/commons-logging-1.3.5.jar "$oracle_dir"/
oracle_cp="$oracle_dir/spring-boot-4.2.0.jar:$oracle_dir/spring-core-7.1.0.jar:$oracle_dir/spring-beans-7.1.0.jar:$oracle_dir/spring-context-7.1.0.jar:$oracle_dir/spring-expression-7.1.0.jar:$oracle_dir/commons-logging-1.3.5.jar"
git -C "$JAVA_REPO" show 283e01a81fad40b05ff1f9a0b0586fcbf13e0205:platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/registry/FunctionDefaults.java \
  > "$oracle_dir/FunctionDefaults.java"
javac -sourcepath '' -d "$oracle_dir" -cp "$oracle_cp" \
  "$oracle_dir/FunctionDefaults.java" \
  tools/java-oracles/FunctionDefaultsProbe.java
java -Xmx32m -cp "$oracle_cp:$oracle_dir" FunctionDefaultsProbe \
  > "$oracle_dir/function-defaults-results.tsv"
cmp tools/java-oracles/function-defaults-results.tsv "$oracle_dir/function-defaults-results.tsv"
```

The Rust process tests in `tests/function_defaults.rs` cover its own CLI,
environment and precedence behavior, startup rejection before binding/catalog
access, and the resolver's per-function budget check.

## Hibernate Validator `@NotBlank`

`NotBlankProbe.java` calls the actual pinned Hibernate Validator 9.1.6.Final
`NotBlankValidator` with `jakarta.validation-api` 3.1.1. Its 15 cases show that
the validator delegates to Java `String.isBlank`: null, empty, ASCII/C0 spaces,
U+1680, U+2003, U+2028 and U+3000 are rejected, while U+0085, NBSP (U+00A0),
U+2007, U+202F and nonblank strings are accepted. It is validator-level
evidence, not a full Spring controller or HTTP server. The pinned controller,
exception-handler and error-response source hashes are in
`notblank-provenance.json`, together with the artifact and probe hashes.

Use the two binary JARs recorded there; include only binary JARs in the
classpath and compile with `-sourcepath ''` so javac never implicitly compiles
sources from the classpath:

```sh
oracle_dir=/tmp/nanofaas-notblank-oracle
mkdir -p "$oracle_dir"
cp /path/to/hibernate-validator-9.1.6.Final.jar \
  /path/to/jakarta.validation-api-3.1.1.jar "$oracle_dir"/
oracle_cp="$oracle_dir/hibernate-validator-9.1.6.Final.jar:$oracle_dir/jakarta.validation-api-3.1.1.jar"
javac -sourcepath '' -d "$oracle_dir" -cp "$oracle_cp" \
  tools/java-oracles/NotBlankProbe.java
java -Xmx32m -cp "$oracle_cp:$oracle_dir" NotBlankProbe \
  > "$oracle_dir/notblank-results.tsv"
cmp tools/java-oracles/notblank-results.tsv "$oracle_dir/notblank-results.tsv"
```

The Rust API reuses `java_is_whitespace` for the same predicate and exercises
the 15 cases through real HTTP in `invocation_method_validation`.

## Invocation path matching

`InvocationPathProbe.java` runs the actual Spring 7.1 `PathPatternParser` on the
pinned `InvocationPaths` invoke pattern against the raw paths in
`invocation-path-inputs.json`. It calls `PathContainer.parsePath` and
`matchAndExtract`, so literal matrix-parameter stripping, percent-decoding and
the mixed capture-plus-literal segment are the actual Spring behavior. The
output distinguishes an empty captured name, encoded semicolons/slashes, matrix
parameters on captured segments and a trailing slash. Base-segment parameters
and query preservation are additionally exercised by Rust regression tests. It is matcher-level evidence, not the full filter,
controller or HTTP server.

`invocation-path-provenance.json` records the pinned `InvocationPaths.java`
hash, the Spring Web 7.1.0 binary artifact and the input/generator/output
hashes. Include `spring-web-7.1.0.jar` plus its `spring-core`/`commons-logging`
dependencies from `configuration-provenance.json`:

```sh
oracle_dir=/tmp/nanofaas-path-oracle
mkdir -p "$oracle_dir"
cp /path/to/spring-web-7.1.0.jar /path/to/spring-core-7.1.0.jar \
  /path/to/commons-logging-1.3.5.jar "$oracle_dir"/
oracle_cp="$oracle_dir/spring-web-7.1.0.jar:$oracle_dir/spring-core-7.1.0.jar:$oracle_dir/commons-logging-1.3.5.jar"
javac -sourcepath '' -d "$oracle_dir" -cp "$oracle_cp" \
  tools/java-oracles/InvocationPathProbe.java
PATH_ORACLE_CLASSPATH="$oracle_cp:$oracle_dir" python3 - <<'PY'
import json, os, subprocess
from pathlib import Path
root = Path("tools/java-oracles")
inputs = json.loads((root / "invocation-path-inputs.json").read_text())
actual = subprocess.check_output([
    "java", "-Xmx32m", "-cp", os.environ["PATH_ORACLE_CLASSPATH"],
    "InvocationPathProbe", *inputs,
])
assert actual == (root / "invocation-path-results.tsv").read_bytes()
PY
```

The Rust API normalizes literal matrix parameters per raw segment before the
inner Axum router matches; the source-derived expectations are exercised by the
`rate_limit` HTTP regressions. This probe does not start the Java control plane.


## Scheduling index policies (M3 preparation)

`SchedulingIndexProbe.java` executes the two pinned Java indexes on 18 cases:
round-robin batches of two versus global order, pure selection/defer, blocked
and future heads, two generations sharing a function name, duplicate identity,
idempotent removal, clear/reuse and the turn effect of removing a middle ticket.
This tests the real index implementations, not the queue engine or HTTP server.
`scheduling-index-provenance.json` records seven source hashes, the baseline
commit, JDK version and generator/output hashes. No external Java dependency
is needed. With Java 25 selected, reproduce from the reference Git repo in `JAVA_REPO`:

```bash
python3 - <<'PY_SCHEDULER'
import hashlib, json, os, subprocess, tempfile
from pathlib import Path
root = Path('tools/java-oracles')
manifest = json.loads((root / 'scheduling-index-provenance.json').read_text())
with tempfile.TemporaryDirectory(prefix='nanofaas-index-oracle-') as temporary:
    directory = Path(temporary)
    sources = []
    for entry in manifest['sources']:
        data = subprocess.check_output([
            'git', '-C', os.environ['JAVA_REPO'], 'show',
            manifest['sourceCommit'] + ':' + entry['path'],
        ])
        assert hashlib.sha256(data).hexdigest() == entry['sha256']
        source = directory / Path(entry['path']).name
        source.write_bytes(data)
        sources.append(str(source))
    probes = [('SchedulingIndexProbe', 'scheduling-index-results.tsv'),
              ('SchedulingIndexReviewProbe', 'scheduling-index-review-results.tsv')]
    subprocess.run(['javac', '-sourcepath', '', '-d', temporary, *sources,
                    *(str(root / (name + '.java')) for name, _ in probes)], check=True)
    for name, expected in probes:
        actual = subprocess.check_output([
            'java', '-Xmx32m', '-cp', temporary, name,
        ])
        assert actual == (root / expected).read_bytes()
PY_SCHEDULER
```

The independent `SchedulingIndexReviewProbe.java` adds eight cases without
changing the initial corpus: UTF-16 execution-id ordering and attempt tie breaks,
expired deadlines left for the engine, and no readiness-predicate call for a
future head. Its hashes are in `scheduling-index-review-provenance.json`, which
refers to the same seven pinned source classes. Both probes run above.

## HTTP pool property normalization

`HttpPoolPropertiesProbe.java` executes the actual Spring Boot 4.2.0 Binder
and pinned `HttpClientProperties` constructor for the eight remaining pool
properties. Its 82 rows include empty/whitespace, zero/negative normalization,
positive/hexadecimal values, Java int boundaries, and combined max-connections /
pending-capacity fallback cases. Source, generator and output hashes are in
`http-pool-properties-provenance.json`; binary JAR hashes are referenced there.

The constructor's `maxConnections * 2` really overflows for values above
1,073,741,823. A positive explicit pending cap bypasses that fallback result.
This probe observes binding and constructor output, including negative derived
capacities; it does **not** execute the Reactor builder, the full Java server,
or environment precedence. The builder's subsequent rejection is a separate
source finding in the outbound pool review. No Rust runtime delivery is implied.

With the same isolated JDK and six binary JARs as the function-default probe,
set `oracle_dir` and `oracle_cp` as above, then run from the Rust repository:

```sh
git -C "$JAVA_REPO" show 283e01a81fad40b05ff1f9a0b0586fcbf13e0205:platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/config/HttpClientProperties.java \
  > "$oracle_dir/HttpClientProperties.java"
javac -sourcepath '' -d "$oracle_dir" -cp "$oracle_cp" \
  "$oracle_dir/HttpClientProperties.java" tools/java-oracles/HttpPoolPropertiesProbe.java
java -Xmx32m -cp "$oracle_cp:$oracle_dir" HttpPoolPropertiesProbe \
  > "$oracle_dir/http-pool-properties-results.tsv"
cmp tools/java-oracles/http-pool-properties-results.tsv "$oracle_dir/http-pool-properties-results.tsv"
```


## Endpoint address references (D14)

`EndpointAddressProbe.java` executes the pinned DispatchConnectionPool's
`endpointAddress` body, with only Nullable annotations removed and a fixture
main added. It uses JDK URI/InetSocketAddress; no application framework or DNS
lookup is involved. `endpoint-address-inputs.json` lists the 26 inputs in row
order; results and source/generator hashes have the `endpoint-address-` prefix.
This is not a full Java registration-controller or HTTP error-status oracle.

With JDK 25, from the repository root:

```sh
mkdir -p .local/endpoint-address-oracle
javac -J-Xmx128m -J-XX:ActiveProcessorCount=2 -sourcepath '' \
  -d .local/endpoint-address-oracle tools/java-oracles/EndpointAddressProbe.java
java -Xmx32m -XX:ActiveProcessorCount=2 -cp .local/endpoint-address-oracle \
  EndpointAddressProbe > .local/endpoint-address-oracle/results.tsv
cmp tools/java-oracles/endpoint-address-results.tsv .local/endpoint-address-oracle/results.tsv
```

The approved [D14 decision](../../docs/reviews/2026-12-02-endpoint-reference-parsing.md)
uses the existing Rust HTTP/HTTPS URL parser for references, explicitly recording
where the executed Java URI behavior differs.

## Generation lifecycle and capacity state

`CapacityStateProbe.java` executes 18 sequential observations against five
unchanged Java sources pinned in `capacity-state-provenance.json`. Results are
in `capacity-state-results.tsv`; Codex independently rebuilt and reproduced the
output byte for byte with the recorded JDK. This covers lifecycle, configured
and effective concurrency, pause behavior and final drain; it does not execute
the registry, listeners, scheduler, concurrent races or HTTP server.

Reproduce by extracting each listed source with `git show SOURCE_COMMIT:PATH`
into an isolated directory and compiling it together with the probe:

```sh
JDK/bin/javac -sourcepath '' -d classes sources/*.java CapacityStateProbe.java
JDK/bin/java -cp classes it.unimib.datai.nanofaas.controlplane.capacity.CapacityStateProbe
```

No SDK, Java checkout or system JDK configuration is modified.

## Pending-work reservations

`PendingWorkProbe.java` executes five unchanged sources pinned in
`pending-work-provenance.json`. The fixture `pending-work-fixtures/InvocationTask.java`
is an inert marker record replacing only the payload type; the pending store
never calls it. This verifies store bookkeeping and payload identity, not real
invocation/lease behavior or the engine.

The results contain 16 observations of legal transitions plus one explicitly
labeled invalid-transition diagnostic: calling finishSubmit on a claimed ticket
before commit leaves Java's claimed set stale and reports pending=-1. That call
is outside the inspected engine protocol; it is not an acceptance requirement
for Rust and is not reported as a reachable production bug.

Extract the five listed sources from the pinned commit into `sources/`, copy the
fixture there as `InvocationTask.java`, then compile/run with the recorded JDK:

```sh
JDK/bin/javac -sourcepath '' -d classes sources/*.java PendingWorkProbe.java
JDK/bin/java -cp classes it.unimib.datai.nanofaas.execution.PendingWorkProbe
```


## Engine pass (2026-12-02)

`EnginePassProbe.java` executes 18 unchanged pinned Java source files: engine,
store, both indexes and their value/interface types. Four explicit fixtures replace
only the payload carrier, observation hook and SLF4J logging. This is not a full
server, capacity-registry or transport integration test; no worker or switch runs.
`engine-pass-provenance.json` records every source/fixture/output hash.

```bash
python3 tools/java-oracles/run_engine_pass_probe.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk25 \
  --output /tmp/nanofaas-engine-probe-empty
```

The output has 24 ordinary observations across both strategies, plus four
`DIAGNOSTIC-*` observations. With 65 ready tickets whose queue deadlines have all
elapsed, one pass expires 64 and submits the 65th. A separate controlled-clock
case crosses the queue deadline during lease acquisition and is also submitted.
The ready-ticket burst is reported as
[Java issue #291](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/291).
These diagnostics record Java behavior; they are not required Rust conformance
expectations. The ordinary rows cover reservation/lease separation, future work,
expiry equality, failed submit, removal during acquisition, blocked reservations,
removal, one-shot draining and disposal. Each fixture starts a fresh engine.

## Engine hot switching (2026-12-02)

`EngineSwitchProbe.java` adds 24 observations to the same pinned engine sources
and four explicit stand-ins, reusing only the `EnginePassProbe` fixture helper.
`engine-switch-provenance.json` pins that base provenance and the new probe/output.
The runner extracts and hash-checks the actual Java sources again in an empty
scratch directory:

```bash
python3 tools/java-oracles/run_engine_pass_probe.py --probe switch \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk25 \
  --output /tmp/nanofaas-switch-probe-empty
```

Both switch directions preserve ready/delayed work, invalidate an uncommitted
claim (including an away-and-back switch), and preserve already committed work
and retry publication. Invalid targets do not notify the observer; an observer
failure does not undo a successful switch. A 10,001-reservation switch is refused
with `TEMPORARY_CAP`, while requesting the current strategy remains a no-op.
A controlled monotonic supplier forces `TIMEOUT`; the original queued work still
executes. These are synchronous engine observations, not worker/HTTP/provider
integration, real capacity accounting, a benchmark or automatic Rust conformance.

## JDK whitespace codepoints

`JavaWhitespaceProbe.java` enumerates `Character.isWhitespace(int)` for every codepoint
with Temurin 25.0.5.1+2. `java-whitespace-codepoints.txt` contains all 25 positive results;
`java-whitespace-provenance.json` records hashes and commands. The Rust independent test
compares the shared predicate for every Unicode scalar and checks mixed blank/nonblank
strings. This supplements the 15 Hibernate NotBlank rows; it does not certify HTTP binding.

## Management exposure matching (preparation only)

`ManagementExposureProbe.java` executes the official Boot 4.2.0
`IncludeExcludeEndpointFilter` with its real Binder and Environment. The 36 rows in
`management-exposure-results.tsv` use the pinned application's `health,prometheus` lower
priority default and a scalar override; input labels are Base64, except `ABSENT`.
An empty override falls back to Boot's `health` alone; an all-space override or empty CSV
item fails. Whole `*`, endpoint ID validation, punctuation normalization and ASCII trim
are observed rather than assumed. Provenance records all eight binary artifact hashes.

Compile/run commands in `management-exposure-provenance.json` require a directory holding
those listed binaries. `-sourcepath ''` prevents accidental compilation from source JARs.
The three booleans indicate matching `health`, `prometheus`, `info`; they do not prove the
endpoints exist in a complete Java server. No endpoint availability, full HTTP behavior,
CLI/environment alias or Rust configuration support is claimed by this preparation.
