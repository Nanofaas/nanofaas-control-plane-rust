# Java function producer for a Rust distribution

The pinned Java recipe `local-demo` selects `word-stats` using Java Lite in
JVM mode. Gradle 9.9.3 with JDK 25 and the unchanged Gradle plugin v0.1.3
(`b24c10abe813de76952f5f2502c0185459965a52`) built its original
`:functions:java:word-stats-lite:installDist` task in a disposable copy.
The dry-run and the actual build contained no `:control-plane:` tasks.
Gradle configured the Java checkout, built the function and its dependencies,
and produced an executable launcher plus the original SDK JARs.

On an isolated local network, the Rust core release from `2f9652d` invoked
that launcher as an EXTERNAL function. The string `Mela pera mela`
returned the exact three-word result. The SDK callback was accepted with
HTTP 204, attempt 1 and the original trace ID. The upstream checkout and
the SDK were unchanged. This check covers the producer, the artifact and
runtime interoperability. The staged Java image then passed the same
invocation and callback check. Emitting the combined distribution report
and integrating this step into Rust recipe assembly remain open.

The plugin’s `stageRecipe` invokes the producers of all recipe targets,
including the Java control plane. A Rust assembly can call the individual
Java function producer and keep control-plane assembly in Cargo. For the
JVM Java Lite image the original plugin stages `lib/` and writes
`jvm.options` and `launch.args`. Spring functions use `bootJar` and a staged
`app.jar`. The five aliases in the checked-in multifunction one-shot recipe
also rely on shared Dockerfiles: each resolves to the same original Rust
one-shot Dockerfile, with the upstream repository as build context.

[Plugin source for the producer mapping and staging](https://github.com/Nanofaas/nanofaas-gradle-plugin/tree/v0.1.3/src/main/java/it/unimib/datai/nanofaas/gradle)

## Reproduction

Set `SERVER_BINARY` to an absolute path, set `JAVA_HOME` to JDK 25, and
use a `TMPDIR` with room for Gradle. The GitHub CLI must be able to read
the pinned plugin repository. The test runs with only loopback available.

```sh
set -eu
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
mkdir "$stage/java" "$stage/plugin" "$stage/tmp"
git -C "${JAVA_CHECKOUT:-../nanofaas}" archive "$base" | tar -xf - -C "$stage/java"
repo=Nanofaas/nanofaas-gradle-plugin
commit=b24c10abe813de76952f5f2502c0185459965a52
test "$(gh api "repos/$repo/commits/v0.1.3" --jq .sha)" = "$commit"
gh api "repos/$repo/tarball/$commit" > "$stage/plugin.tar.gz"
tar -xzf "$stage/plugin.tar.gz" --strip-components=1 -C "$stage/plugin"
(
  cd "$stage/java"
  export GRADLE_USER_HOME="$stage/gradle" TMPDIR="$stage/tmp"
  export GRADLE_OPTS="-Djava.io.tmpdir=$stage/tmp"
  ./gradlew --no-daemon --console=plain --max-workers=4 --dry-run \
    -PnanofaasGradlePluginDir="$stage/plugin" :functions:java:word-stats-lite:installDist
  ./gradlew --no-daemon --console=plain --max-workers=4 \
    -PnanofaasGradlePluginDir="$stage/plugin" :functions:java:word-stats-lite:installDist
)
install="$stage/java/functions/java/word-stats-lite/build/install/word-stats-lite"
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  PYTHONPATH="$PWD/scripts" exec python3 -B tools/java-oracles/recipe-producer/check_word_stats.py \
    "$1" "$2" "$3"' sh "$SERVER_BINARY" "$JAVA_HOME/bin/java" "$install/bin/word-stats-lite"
```

## Java Lite image staging

The same `installDist` output was staged as `lib/` plus the original
JVM argfile layout. The pinned checkout’s unchanged
`deploy/recipes/Dockerfile.jvm` built the image on an isolated local
Docker Engine 20.10.24 with its original base images preloaded.
The function ran without external networking as the nonroot process in that
image. Rust invoked it with HTTP 200, returned the expected three-word
result, and acknowledged its actual SDK callback with HTTP 204 and the
original trace. The daemon removed the test container on exit.

The image occupied 95,515,368 bytes and its Docker archive
97,097,728 bytes. This is the Java Lite function image, separate from the
Rust control-plane executable and its memory measurements. The two
observed base manifest digests were:

- `eclipse-temurin:25-jdk` — `sha256:eb239215d8ac266fa3bee3a79b24274dcfb53ce7e762d24d2147685435b1aaec`
- `gcr.io/distroless/base-debian13:nonroot` — `sha256:b829eafe301110cc1d4e506c54a34d3bec972934911e26c10cbd2900f85ab252`

With the staged Java checkout and `install` from the preceding example,
set `TEST_DOCKER_SOCKET` to an absolute path for the disposable daemon.
Run the smoke in the same private network namespace as that daemon.
Preload its two base images before isolating the network for the build.
The VFS-backed test daemon needed more than its initial 4 GiB workspace
to copy the intermediate builder layers. The successful run had a
12 GiB tmpfs ceiling for the disposable daemon.

```sh
set -eu
test -S "$TEST_DOCKER_SOCKET"
mkdir -p "$stage/context"
cp -R "$install/lib" "$stage/context/"
: > "$stage/context/jvm.options"
printf '"%s"\n' '-cp' 'lib/*' \
  'it.unimib.datai.nanofaas.examples.wordstatslite.WordStatsLite' > "$stage/context/launch.args"
image=nanofaas-port/word-stats-lite:local
env -u DOCKER_CONTEXT DOCKER_BUILDKIT=0 docker --host "unix://$TEST_DOCKER_SOCKET" \
  build --pull=false --network host --tag "$image" \
  -f "$stage/java/deploy/recipes/Dockerfile.jvm" "$stage/context"
env -u DOCKER_CONTEXT docker --host "unix://$TEST_DOCKER_SOCKET" \
  save -o "$stage/word-stats-lite.tar" "$image"
python3 - "$stage/start-function" "$(command -v docker)" "$TEST_DOCKER_SOCKET" "$image" <<'PYTHON'
from pathlib import Path
import shlex
import sys

launcher, docker, socket, image = sys.argv[1:]
command = [docker, '--host', 'unix://' + socket, 'run', '--rm',
           '--network', 'host', '--env', 'CALLBACK_URL', image]
path = Path(launcher)
path.write_text('#!/bin/sh\nexec ' + shlex.join(command) + '\n')
path.chmod(0o700)
PYTHON
PYTHONPATH="$PWD/scripts" python3 -B tools/java-oracles/recipe-producer/check_word_stats.py \
  "$SERVER_BINARY" "$JAVA_HOME/bin/java" "$stage/start-function"
```
