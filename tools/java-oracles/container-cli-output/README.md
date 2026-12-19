# Docker-compatible CLI output drain

The Java executor returns exit 124 when a successful process writes more than
the pipe can hold. It waits for the child's exit before consuming either
output stream. The probe compiles the original executor and runs a local
child JVM. Docker, network and credentials are unnecessary.
[Java issue #310](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/310)

From the Rust repository, with `JAVA_REPO` pointing to the Java checkout, JDK 25 on PATH
and `SLF4J_JAR` pointing to an absolute path for `slf4j-api-2.0.20.jar`:

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
provider_src=platform/modules/container-deployment-provider/src/main/java/it/unimib/datai/nanofaas/modules/containerdeploymentprovider
for class in CliCommandExecutor ExecutionResult ProcessCliCommandExecutor; do
  git -C "$JAVA_REPO" show "$java_base:$provider_src/$class.java" > "$oracle_dir/$class.java"
done
javac -cp "$SLF4J_JAR" -d "$oracle_dir" "$oracle_dir/"*.java tools/java-oracles/container-cli-output/CliOutputProbe.java
timeout 12s java -cp "$oracle_dir:$SLF4J_JAR" it.unimib.datai.nanofaas.modules.containerdeploymentprovider.CliOutputProbe
```

Three runs on Linux x86_64 with Temurin 25.0.5.1 produced the same result:

```text
small: exit=0 bytes=128
large: exit=124 timeout=true
drained: exit=0 bytes=262144
```

The 1.2 s deadline keeps the failure reproducible. Java's default deadline
is two minutes. The drained control runs the same large child command.

## Rust checkpoint

The private `cli_command` runner uses `ChildProcess` for direct-child
ownership. Wait, stdout and stderr are polled concurrently under one deadline.
Child arguments go directly to the executable. The two output streams are
captured independently, with up to 1 MiB per stream. Overflow fails the
command so a caller cannot use a partial listing to authorize removal.
On cancellation the shared owner kills and reaps the direct child and the
runner drops the pipe readers. Descendant termination is out of scope for the
runner.

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib cli_command_tests
```

The 10 local tests cover 300 KiB on each pipe, literal arguments, overflow
and its exact boundary, a pipe inherited beyond direct-child exit and
cancellation before a late marker write. The existing real-child reaping
check still passes in the 24-test Kubernetes exec group. The adapter will
consume the runner in its separate lifecycle increment.

The control-plane library suite with default features disabled passed 919
tests with one ignored. Clippy passed with warnings denied, and the scoped
architecture check passed all 28 Linux Cargo dependency profiles.
