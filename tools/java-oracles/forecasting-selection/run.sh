#!/bin/sh
set -eu
: "${JAVA_REPO:?Set JAVA_REPO to the Java control-plane checkout}"
: "${JAVA_ORACLE_CLASSPATH:?Set the probe dependencies as described in README.md}"
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "$JAVA_REPO" archive "$base" \
    platform/libs/control-plane-spi/src/main/java \
    platform/libs/forecasting-api/src/main/java \
    platform/modules/forecasting/src/main/java > "$probe_dir/upstream.tar"
tar -xf "$probe_dir/upstream.tar" -C "$probe_dir"
source_path=$(find "$probe_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$probe_dir/classes" \
    tools/java-oracles/forecasting-selection/ForecastSelectionProbe.java
java -cp "$probe_dir/classes:$JAVA_ORACLE_CLASSPATH" \
    it.unimib.datai.nanofaas.modules.forecasting.ForecastSelectionProbe
