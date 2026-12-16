# One-shot execution admission across replicas

The original Java pool reserves a physical slot by execution ID. Changing the
attempt number or closing the logical invocation does not make the same
execution eligible on the other replica. An unrelated execution can use it.
A matching release receipt lets the original execution retry.

Run with JDK 25 from the Rust repository, with the Java checkout beside it.
The probe builds the original Java pool and SPI without third-party jars.
It controls receipt observation with a synchronous test executor and fake
probe. It performs no network or container operations.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
for module in platform/libs/control-plane-spi platform/libs/container-deployment-runtime; do
  git -C "$JAVA_REPO" archive "$java_base" "$module/src/main/java" | tar -xf - -C "$oracle_dir"
done
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/container-execution-admission/ExecutionAdmissionProbe.java
java -cp "$oracle_dir/classes" it.unimib.datai.nanofaas.containerdeployment.ExecutionAdmissionProbe
```

Both runs on Temurin 25.0.5.1 produced these results.

```text
sameExecution=refusedWhileReserved,refusedAfterSend,refusedAfterClose,admittedAfterReceipt
unrelatedExecution=admittedOnSecondReplica
```
