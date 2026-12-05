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

Reproduce from the Rust repository, with the local toolchain activated:

```bash
export SDK_ROOT="$(realpath ../nanofaas/sdks/rust)"
python3 - <<'PY'
import json, os, shutil
from pathlib import Path
probe = Path('.local/sdk-probe')
(probe / 'src').mkdir(parents=True, exist_ok=True)
shutil.copyfile('tests/fixtures/sdk_function.rs', probe / 'src/main.rs')
(probe / 'Cargo.toml').write_text('''[package]
name = "nanofaas-sdk-compatibility-probe"
version = "0.0.0"
edition = "2024"
publish = false
[workspace]
[dependencies]
nanofaas-sdk = { path = SDK_PATH }
serde_json = "1"
tokio = { version = "1", features = ["rt", "macros", "net", "signal"] }
'''.replace('SDK_PATH', json.dumps(str(Path(os.environ['SDK_ROOT']).resolve()))))
PY
cargo build --manifest-path .local/sdk-probe/Cargo.toml --target-dir target/sdk-probe
cargo build -p nanofaas-control-plane --locked
python3 scripts/check_sdk_rust_local.py \
  --server-binary target/debug/nanofaas-control-plane \
  --function-binary target/sdk-probe/debug/nanofaas-sdk-compatibility-probe
```

The probe's own Cargo.lock is created under `.local/sdk-probe`; retain it and add
`--locked` for subsequent builds of that probe. Its dependencies and output stay
outside the production workspace and SDK source tree.

This is M1 EXTERNAL dispatch compatibility, with callbacks unset and retry zero;
it does not establish full SDK lifecycle/callback compatibility. The Python SDK check below covers the same EXTERNAL slice. Other SDK language
runtimes and callback/retry behavior remain separate acceptance checks.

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
    --node "$2" --sdk-root "$3"' \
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
    --function-binary "$2"' sh "$SERVER_BINARY" "$stage/probe"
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
    --server-binary "$1" --java "$2" --classpath "$3"' \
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
    --server-binary "$1" --java "$2" --classpath "$3"' \
  sh "$SERVER_BINARY" "$(command -v java)" "$classpath"
```
