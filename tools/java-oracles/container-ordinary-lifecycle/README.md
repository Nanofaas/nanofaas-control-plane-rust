# Ordinary Docker replica lifecycle

This probe runs the original Java local provider and its real managed pool.
It supplies a fake container inventory and an immediate readiness response.
It exercises admission and lifecycle without a Docker daemon or runtime HTTP
server.

With two ordinary replicas and per-replica concurrency two, the provider
alternates between them and refuses a fifth reservation. Recovery creates a
fresh invocation target identity. A reservation from the previous identity
cannot send even when the addresses are unchanged. For a busy replica,
scale-down reports drain failure and leaves the container intact. Explicit
DELETE waits for the function timeout and then removes it.

At a configured concurrency of 1,073,741,824 with two replicas, the
Java provider admits only one dispatch because the signed product overflows.
The Rust pool's shared limit calculation caps the product at `i32::MAX`.
[Java issue #314](https://github.com/Nanofaas/nanofaas/issues/314)

Use the [same cached jars as the namespace recovery probe](../container-delete-namespace/README.md).
Run with JDK 25 from the Rust repository, with the Java checkout beside it.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
for module in platform/libs/common platform/libs/control-plane-spi platform/libs/container-deployment-runtime; do
  git -C ../nanofaas archive "$java_base" "$module/src/main/java" | tar -xf - -C "$oracle_dir"
done
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/container-ordinary-lifecycle/OrdinaryLifecycleProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.containerdeployment.OrdinaryLifecycleProbe
```

Observed on Linux x86_64 with Temurin 25.0.5.1.

```text
order=[http://replica-1:8080, http://replica-2:8080, http://replica-1:8080, http://replica-2:8080] extra=refused oldGeneration=refused newGeneration=admitted
busyScaleDown=refusedWithoutRemoval busyDelete=removedAfterDrainBudget
overflow replicas=2 perReplica=1073741824 admitted=1 second=refused
```
