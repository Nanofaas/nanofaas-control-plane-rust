#!/bin/sh
set -eu
: "${1:?Pass a classpath with Jackson core, databind and annotations}"
classpath=$1
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source=platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot
for file in api/OneShotSettings coordination/EpochSettings; do
    git -C ../nanofaas show "$base:$source/$file.java" > "$probe_dir/${file##*/}.java"
done
git -C ../nanofaas show "$base:docs/contracts/one-shot/examples/workflow-test-config.json" > "$probe_dir/workflow-test-config.json"
cmp tools/java-oracles/one-shot-settings/workflow-test-config.json "$probe_dir/workflow-test-config.json"
javac -cp "$classpath" -d "$probe_dir/classes" "$probe_dir"/*.java tools/java-oracles/one-shot-settings/SettingsProbe.java
java -cp "$probe_dir/classes:$classpath" SettingsProbe "$probe_dir/workflow-test-config.json"
