# Unchanged Rust SDK: local integration

The existing Rust SDK at Java reference
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205` was used as a path dependency of a
separate test function. It is not a dependency of the control-plane workspace.
The 262 tracked SDK files still match their pre-port SHA-256 baseline.

The local chain client → Rust control plane → Rust SDK runtime → handler passed
three cases: handler-selected HTTP 200, 404 and 500. All three are successful
invocation envelopes, with the selected HTTP status preserved. Checks also cover
execution identity, trace identity, metadata, transport headers overriding forged
body headers, lowercase response header keys with the original ETag value, and
immediate terminal execution status. Both processes bind only loopback interfaces.

The Rust SDK at `8a681ff4a83badd28f8350f68f227737e8cb5ce8` also
passed callback, retry and keyed replay against the core release from
`2f9652d`. Each of the 200, 404 and 500 cases observed two physical
attempts with the same payload and trace, a 204 callback with attempt 2,
and a replay without a third dispatch. The check without these flags
continued to pass. All six upstream SDK runtimes now have local EXTERNAL
dispatch evidence with this same set of retry, callback and replay checks.
These checks cover warm HTTP execution. Image assembly and one-shot
deployment have separate acceptance criteria.

To reproduce, set `SERVER_BINARY` to an absolute path and put Cargo on
`PATH`. Use a `TMPDIR` with room for a disposable Rust build. The fixture
is added as a Cargo example only to the extracted SDK copy. That uses
the original SDK lockfile and leaves the upstream checkout untouched.

```sh
set -eu
fixture="$PWD/tests/fixtures/sdk_function.rs"
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "${JAVA_CHECKOUT:-../nanofaas}" archive "$base" -- sdks/rust |
  tar -xf - -C "$stage"
mkdir -p "$stage/sdks/rust/examples" "$stage/tmp"
cp "$fixture" "$stage/sdks/rust/examples/nanofaas_compat.rs"
(
  cd "$stage/sdks/rust"
  export CARGO_HOME="$stage/cargo" CARGO_TARGET_DIR="$stage/target" TMPDIR="$stage/tmp"
  cargo fetch --locked --target x86_64-unknown-linux-gnu
  cargo build --locked --offline --example nanofaas_compat
)
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec python3 -B scripts/check_sdk_rust_local.py \
    --server-binary "$1" --function-binary "$2" --callbacks --retries --idempotency' \
  sh "$SERVER_BINARY" "$stage/target/debug/examples/nanofaas_compat"
```

## Unchanged Python SDK runtime

The release core also passed the real Python SDK chain for handler-selected
200, 404 and 500, execution and trace identity, input, transport-header filtering,
D10 lowercase keys with unchanged ETag value and terminal status. The SDK's
Python context does not expose Rust's metadata accessor, so the probe does not
invent one. No SDK code was edited; all 262 tracked SDK hashes remained unchanged.

Task 2a additionally ran the optional unchanged-SDK `--callbacks` path against
the debug server: the SDK delivered its real callback through the local
observing forwarder for handler-selected 200, 404 and 500. Every callback was
acknowledged `204` with `X-Dispatch-Attempt: 1` and the Python SDK trace id; the
terminal execution status remained `success`. This is callback-acknowledgment
compatibility for the unchanged SDK, not proof of retry or keyed lifecycle
parity.

Python 3.12 and dependencies from the SDK's own `uv.lock` were installed only
inside the workspace. A copied manifest/lock resolves dependencies; the actual
runtime imports the original SDK source with bytecode writes disabled.

```sh
mkdir -p .local/sdk-python-probe
cp ../nanofaas/sdks/python/{pyproject.toml,uv.lock} .local/sdk-python-probe/
UV_CACHE_DIR="$PWD/../.toolchains/uv-cache" \
UV_PYTHON_INSTALL_DIR="$PWD/../.toolchains/python" \
uv sync --frozen --extra test --no-install-project \
  --project .local/sdk-python-probe --python 3.12
python3 scripts/check_sdk_python_local.py \
  --server-binary artifacts/m1-core/nanofaas-control-plane \
  --python .local/sdk-python-probe/.venv/bin/python \
  --sdk-root ../nanofaas/sdks/python
```

The handler fixture belongs to the Rust test repository. The interpreter path
must retain its virtual-environment location; dereferencing that symlink before
launch would bypass its installed dependencies. Local results are recorded in
`.local/core-artifact-python-sdk.txt`.

## Unchanged JavaScript SDK runtime

Node 24.16.0 ran the JavaScript SDK built from
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with its original
`package-lock.json`. The real SDK and the core release binary from
`2f9652d` ran in a local network namespace with only loopback enabled.
For each handler-selected HTTP status 200, 404 and 500, the probe checked
input, metadata, trace and execution IDs, header filtering and the original
ETag value. The first dispatch received a synthetic retryable 503. The
second preserved the payload and trace, and the real SDK callback was
acknowledged with 204 and attempt 2. A keyed replay returned the same
envelope and HTTP status without a third dispatch. The same shared driver
also passed the Python SDK callback, retry and keyed replay checks.

Set `SERVER_BINARY` to an absolute path to the core executable and put
Node 24 and npm on `PATH`. The build installs locked npm dependencies in
the disposable directory. The execution requires Linux user and network
namespaces and `ip`.

```sh
set -eu
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "${JAVA_CHECKOUT:-../nanofaas}" archive "$base" -- sdks/javascript |
  tar -xf - -C "$stage"
(
  cd "$stage/sdks/javascript"
  export npm_config_cache="$stage/npm-cache"
  npm ci --ignore-scripts --no-audit --no-fund
  npm run build
)
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec python3 -B scripts/check_sdk_javascript_local.py --server-binary "$1" \
    --node "$2" --sdk-root "$3" --callbacks' \
  sh "$SERVER_BINARY" "$(command -v node)" "$stage/sdks/javascript"
```

## Unchanged Go SDK runtime

Go 1.26.0 built a test function against the same pinned upstream baseline
and its original dependency locks. The run against the Rust core release
passed the same three handler statuses, request and response metadata
checks, two-attempt dispatch, 204 callback with attempt 2, and replay with
no further dispatch. The server and SDK process ran in a local Linux
network namespace with only loopback.

Use Go 1.26.0 from the [official Go downloads](https://go.dev/dl/), set
`SERVER_BINARY` to an absolute path, and use a `TMPDIR` with room for
the Go compiler cache.

```sh
set -eu
fixture="$PWD/tests/fixtures/sdk_function_go.go"
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "${JAVA_CHECKOUT:-../nanofaas}" archive "$base" -- sdks/go |
  tar -xf - -C "$stage"
mkdir "$stage/tmp"
(
  cd "$stage/sdks/go"
  export GOMODCACHE="$stage/modules" GOCACHE="$stage/cache" GOTMPDIR="$stage/tmp"
  export GOTOOLCHAIN=local GOTELEMETRY=off CGO_ENABLED=0
  go mod download
  GOPROXY=off go build -mod=readonly -o "$stage/probe" "$fixture"
)
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec python3 -B scripts/check_sdk_go_local.py --server-binary "$1" \
    --function-binary "$2" --callbacks' sh "$SERVER_BINARY" "$stage/probe"
```

## Unchanged Java Lite SDK runtime

JDK 25 compiled the original Java Lite and its two upstream libraries from
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. The process used the declared
Jackson 2 runtime. Jackson 3 was present only while compiling the upstream
common library. The fixture passed the 200, 404 and 500 handler responses,
metadata and IDs, callback 204 for attempt 2, and keyed replay without
another dispatch, all against the core release from `2f9652d`. This is the
standalone Java Lite SDK; the Spring-based Java SDK has a separate runtime.

Set `SERVER_BINARY` to an absolute path and put JDK 25 on `PATH`. The
downloaded JARs are verified against the versioned hashes before compile.
Execution uses a Linux user/network namespace with loopback only.

```sh
set -eu
fixture="$PWD/tools/java-oracles/sdk-java-lite"
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "${JAVA_CHECKOUT:-../nanofaas}" archive "$base" -- \
  sdks/java-lite platform/libs/common platform/libs/logging-runtime |
  tar -xf - -C "$stage"
mkdir "$stage/jars" "$stage/compile-only" "$stage/classes"
while read -r digest bucket remote; do
  output="$stage/$bucket/${remote##*/}"
  curl --proto '=https' --fail --silent --show-error \
    "https://repo.maven.apache.org/maven2/$remote" -o "$output"
  printf '%s  %s\n' "$digest" "$output" | sha256sum --check
done < "$fixture/dependencies.tsv"
(
  cd "$stage"
  find sdks/java-lite/src/main/java platform/libs/common/src/main/java \
    platform/libs/logging-runtime/src/main/java -name '*.java' -print > sources.txt
  javac -encoding UTF-8 -cp 'jars/*:compile-only/*' -d classes \
    @sources.txt "$fixture/JavaLiteSdkFunction.java"
)
classpath="$stage/classes:$stage/jars/*:$stage/sdks/java-lite/src/main/resources"
classpath="$classpath:$stage/platform/libs/logging-runtime/src/main/resources"
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec python3 -B scripts/check_sdk_java_lite_local.py \
    --server-binary "$1" --java "$2" --classpath "$3" --callbacks' \
  sh "$SERVER_BINARY" "$(command -v java)" "$classpath"
```

## Unchanged Java Spring SDK runtime

The Spring-based SDK from the same upstream baseline ran its original
auto-configuration in a Spring Boot 4.2.0 process on JDK 25. The fixture
uses Maven to resolve the test classpath with the upstream Boot BOM and
explicit logging dependencies. It compiles the original SDK, common and
logging-runtime sources and uses their unchanged resources. This verifies
runtime interoperability before SDK distribution and Gradle integration
acceptance.

For the three handler-selected statuses 200, 404 and 500, the core
preserved the function result and metadata. One synthetic retryable
failure preceded each successful physical dispatch. The real Spring SDK
callback was acknowledged with 204 and attempt 2. A keyed replay returned
the original result without another dispatch. Both processes used loopback
in an isolated local namespace.

Set `SERVER_BINARY` to an absolute path and put Maven and JDK 25 on
`PATH`. Use a `TMPDIR` with room for the disposable Maven repository.

```sh
set -eu
fixture="$PWD/tools/java-oracles/sdk-java-spring"
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "${JAVA_CHECKOUT:-../nanofaas}" archive "$base" -- \
  sdks/java platform/libs/common platform/libs/logging-runtime |
  tar -xf - -C "$stage"
printf '%s\n' '<settings xmlns="http://maven.apache.org/SETTINGS/1.2.0"/>' > "$stage/settings.xml"
export MAVEN_OPTS="-Djava.io.tmpdir=$stage"
mvn --batch-mode --no-transfer-progress -f "$fixture/pom.xml" \
  -gs "$stage/settings.xml" -s "$stage/settings.xml" -Dmaven.repo.local="$stage/m2" \
  org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath \
  -Dmdep.outputFile="$stage/classpath.txt"
classpath=$(cat "$stage/classpath.txt")
(
  cd "$stage"
  mkdir classes
  find sdks/java/src/main/java platform/libs/common/src/main/java \
    platform/libs/logging-runtime/src/main/java -name '*.java' -print > sources.txt
  javac -encoding UTF-8 -cp "$classpath" -d classes \
    @sources.txt "$fixture/JavaSpringSdkFunction.java"
)
classpath="$stage/classes:$stage/sdks/java/src/main/resources:$classpath"
classpath="$stage/platform/libs/logging-runtime/src/main/resources:$classpath"
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec python3 -B scripts/check_sdk_java_spring_local.py \
    --server-binary "$1" --java "$2" --classpath "$3" --callbacks' \
  sh "$SERVER_BINARY" "$(command -v java)" "$classpath"
```

Both Java process checks accept `--binary-envelope`. This opt-in adds a
handler-decided 201 response whose output is `AP+A`, whose encoding is
`base64`, and whose content type is `application/octet-stream`. The check
requires these fields in the publicly returned and archived envelopes, in
the original SDK callback and after keyed replay. The ordinary three-case
check remains available with the same command.

For the Java test-port baseline, use JDK 25 and the original Gradle
classpath from revision `723b29faa5a41e9880553944f253352cd9172441`.
Store this Gradle init script in a scratch directory as `classpath.gradle`.

```groovy
allprojects { project ->
    if (project.path in [':sdks:java', ':sdks:java-lite']) {
        project.plugins.withId('java') {
            project.tasks.register('writePortTestClasspath') {
                dependsOn project.tasks.named('classes')
                doLast {
                    def output = new File(project.providers.gradleProperty('sdkClassPathDir').get(),
                                          "${project.name}.classpath")
                    output.text = project.sourceSets.main.runtimeClasspath.asPath
                }
            }
        }
    }
}
```

Run the following command in the reference Java checkout with `STAGE`
set to that scratch directory.

```sh
./gradlew --no-daemon -PjavaVersion=25 -I "$STAGE/classpath.gradle" \
  -PsdkClassPathDir="$STAGE" :sdks:java:cleanTest :sdks:java-lite:cleanTest \
  :sdks:java:test :sdks:java-lite:test \
  :sdks:java:writePortTestClasspath :sdks:java-lite:writePortTestClasspath
```

From the Rust checkout use the current core binary as `SERVER_BINARY`.

```sh
for sdk in java java-lite; do
  case "$sdk" in
    java) fixture=tools/java-oracles/sdk-java-spring/JavaSpringSdkFunction.java
          probe=scripts/check_sdk_java_spring_local.py ;;
    java-lite) fixture=tools/java-oracles/sdk-java-lite/JavaLiteSdkFunction.java
               probe=scripts/check_sdk_java_lite_local.py ;;
  esac
  classpath=$(cat "$STAGE/$sdk.classpath")
  mkdir -p "$STAGE/$sdk"
  javac -proc:none -encoding UTF-8 -cp "$classpath" -d "$STAGE/$sdk" "$fixture"
  python3 -B "$probe" --binary-envelope --server-binary "$SERVER_BINARY" \
    --java "$(command -v java)" --classpath "$STAGE/$sdk:$classpath" --callbacks
done
```

## Keyed retry workload with the original Python SDK

The core release built from `376b534` ran with the original SDK at
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` on local loopback. The workload
ran twelve batches of forty distinct 1 KiB inputs, two seconds apart,
with at most eight clients and function concurrency 32. The proxy returned
503 on attempt 1 and forwarded attempt 2 to the SDK. It verified that
both attempts preserved the execution ID, trace and input bytes. Each
successful result was replayed with the same key and a different input.
All 480 replays returned the original result, and all 480 SDK callbacks
received HTTP 204 with attempt 2, the expected trace and the original
output. The proxy observed 960 physical dispatches.

The workload finished in 22.19 seconds. At the ends of the batches the
largest observed retention was 79 keys and 79 outcomes. Both counts and
all six live invocation and HTTP pool gauges were zero 2.37 seconds
after the final batch. The core retention TTL was set to 2 seconds and
retry backoff to 10 ms for this test. Linux reported a peak of 6,664,192
bytes RSS for the Rust control-plane process alone. The fixture and SDK
ran in separate processes.

The test sets `NANOFAAS_MAX_CALLBACK_PAYLOAD_BYTES=8192` on the SDK for
this workload. An initial run with the default 2 MiB reservation per
pending callback hit the SDK's 16 MiB callback budget and returned 429.
The 8 KiB limit covers these test payloads and leaves the SDK source and
production defaults intact. The existing three-case SDK verification
also passed with its default budgets.

Compile a core release, then prepare the locked Python interpreter as
in the SDK section above. `PYTHON` points to the environment interpreter
and `SDK_ROOT` points to the original Python SDK directory extracted from
the pinned commit. The test verifies the artifact manifest before starting.

```sh
cargo run --locked --offline -p xtask -- build --verify --profile release \
  --preset core --output "$ARTIFACT"
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec python3 -B scripts/check_sdk_python_keyed_load_local.py \
    --artifact "$1" --python "$2" --sdk-root "$3" --callbacks' sh "$ARTIFACT" "$PYTHON" "$SDK_ROOT"
```

### Recheck on the isolated packaging cache

The same workload was repeated on loopback with the original Python SDK
from `8a681ff4a83badd28f8350f68f227737e8cb5ce8` and the core release
assembled from `defbf0196a8377f0d05bf34f170771f190976856`.
The artifact manifest matched binary SHA-256
`3b9c5d056c3c96c28cf534b5eaa05a46f83a8efa45264a28096f09e092aa91d9`.

All 480 keyed calls and all 480 replays succeeded. The proxy logged 960
dispatches and 480 acknowledged callbacks. At the sampled checkpoints the
largest retained key and outcome counts were both 79. Both counts and
the live gauges drained to zero 2.35 seconds after the last batch. The
Rust process reached a kernel-reported peak RSS of 6,606,848 bytes.
