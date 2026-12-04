# Docker-compatible CLI output drain

The Java executor returns exit 124 when a successful process writes more than
the pipe can hold. It waits for the child's exit before consuming either
output stream. The probe compiles the original executor and runs a local
child JVM. Docker, network and credentials are unnecessary.
[Java issue #310](https://github.com/Nanofaas/nanofaas/issues/310)

From the Rust repository, with the sibling Java checkout, JDK 25 on PATH
and `SLF4J_JAR` pointing to an absolute path for `slf4j-api-2.0.20.jar`:

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
provider_src=platform/modules/container-deployment-provider/src/main/java/it/unimib/datai/nanofaas/modules/containerdeploymentprovider
for class in CliCommandExecutor ExecutionResult ProcessCliCommandExecutor; do
  git -C ../nanofaas show "$java_base:$provider_src/$class.java" > "$oracle_dir/$class.java"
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
