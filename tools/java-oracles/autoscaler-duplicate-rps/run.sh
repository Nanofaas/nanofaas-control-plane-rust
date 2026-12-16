#!/bin/sh
set -eu
: "${JAVA_REPO:?Set JAVA_REPO to the Java control-plane checkout}"
: "${JAVA_ORACLE_CLASSPATH:?Set the probe dependencies as described in README.md}"
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "$JAVA_REPO" archive "$base" \
    platform/libs/common/src/main/java \
    platform/libs/control-plane-spi/src/main/java \
    platform/libs/workload-metrics/src/main/java \
    platform/modules/autoscaler/src/main/java \
    platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/registry \
    > "$probe_dir/upstream.tar"
tar -xf "$probe_dir/upstream.tar" -C "$probe_dir"
source_path=$(find "$probe_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$probe_dir/classes" \
    tools/java-oracles/autoscaler-duplicate-rps/DuplicateRpsProbe.java
java -cp "$probe_dir/classes:$JAVA_ORACLE_CLASSPATH" DuplicateRpsProbe
