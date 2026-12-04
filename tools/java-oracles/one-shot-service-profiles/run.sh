#!/bin/sh
set -eu
: "${1:?Pass a classpath with Jackson core, databind and annotations}"
classpath=$1
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source=platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot
for file in api/OneShotConfigurationStore api/OneShotSettings api/ServiceProfileStore coordination/EpochSettings; do
    git -C ../nanofaas show "$base:$source/$file.java" > "$probe_dir/${file##*/}.java"
done
git -C ../nanofaas show "$base:platform/modules/offload/src/test/resources/oneshot/profile.json" > "$probe_dir/profile.json"
javac -cp "$classpath" -d "$probe_dir/classes" "$probe_dir"/*.java tools/java-oracles/one-shot-service-profiles/ServiceProfilesProbe.java
java -cp "$probe_dir/classes:$classpath" ServiceProfilesProbe "$probe_dir/profile.json"
