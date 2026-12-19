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

With a 40 ms ordinary drain budget, the Java pool can report timeout even
when the last lease releases within the budget. The fixture closes the
lease after the drain thread enters its 50 ms sleep and checks that the
release is before the deadline. The first wait returns false and an
immediate retry returns true. The Rust pool wakes on the last release and
compares its timestamp with the deadline. [Java issue #343](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/343)

Shrinking three replicas to one removes replica 3 before replica 2. Replica 1
can still admit work while an existing dispatch is active. When scaling from
one to four and replica 3 fails readiness, the provider keeps ready replica 2
and removes replicas 3 and 4. Both operations preserve the invocation target
identity. The fake runtime records actual starts and removals, including the
ready replica 4 that the provider removes after the gap. After requesting
four replicas, the provider reports `desiredReplicas=2` and `readyReplicas=2`
because the status read counts the two tracked replicas. The pinned
`FunctionController` receives this value through `FunctionService` and
`ManagedDeploymentCoordinator`, which returns the provider observation.
This probe exercises the provider with a fake runtime and follows the REST
wiring in source.

A failed rolling timeout update leaves replicas 1 and 3. The probe constructs
`{"timeoutMs":40}` with the original `FunctionUpdateRequest` and applies it to
the initial specification. The local provider writes the timeout to `TIMEOUT_MS`
in the container environment. When the
provider is asked to return to three replicas, it uses the replica count and
tries to create the already occupied index 3. The missing index 2 remains.
[Java issue #315](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/315)

Retrying the identical timeout update also leaves replicas 1 and 3. The
provider returns success without a new launch because it saved the desired
specification before replacing the replicas. Replica 1 still has the old
timeout. [Java issue #316](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/316)

At a configured concurrency of 1,073,741,824 with two replicas, the
Java provider admits only one dispatch because the signed product overflows.
The Rust pool's shared limit calculation caps the product at `i32::MAX`.
[Java issue #314](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/314)

Use the [same cached jars as the namespace recovery probe](../container-delete-namespace/README.md).
Run with JDK 25 from the Rust repository, with the Java checkout beside it.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
for module in platform/libs/common platform/libs/control-plane-spi platform/libs/container-deployment-runtime; do
  git -C "$JAVA_REPO" archive "$java_base" "$module/src/main/java" | tar -xf - -C "$oracle_dir"
done
git -C "$JAVA_REPO" archive "$java_base" \
  platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/registry/FunctionUpdateRequest.java \
  | tar -xf - -C "$oracle_dir"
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
shortDrain releaseWithinBudget=true first=false immediateRetry=true
scaleDown=removed3Then2 retainedBusyReplica=admitted sameGeneration=true
partialScaleUp=retained1And2 removed3And4 sameGeneration=true requested=4 reportedDesired=2 reportedReady=2
identicalTimeoutPatchRetry=returnedSuccess noNewLaunches ready=2 oldReplica1Unchanged=true
failedRollingUpdate=missing2 scaleRetry=conflictAt3 survivors=[1, 3]
overflow replicas=2 perReplica=1073741824 admitted=1 second=refused
```
