#!/bin/sh
set -eu
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C ../nanofaas archive "$base" platform/libs/forecasting-api/src/main/java platform/modules/forecasting/src/main/java | tar -xf - -C "$probe_dir"
sources=$(find "$probe_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
source=platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot/solver/FlowUnits.java
git -C ../nanofaas show "$base:$source" > "$probe_dir/FlowUnits.java"
javac -sourcepath "$sources" -d "$probe_dir/classes" "$probe_dir/FlowUnits.java" tools/java-oracles/one-shot-oracle-grid/OracleGridProbe.java
java -cp "$probe_dir/classes" OracleGridProbe
