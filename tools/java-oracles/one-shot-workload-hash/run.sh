#!/bin/sh
set -eu
: "${JAVA_REPO:?Set JAVA_REPO to the Java control-plane checkout}"
: "${1:?Pass a classpath with Jackson core, databind and annotations}"
classpath=$1
bundle=tools/java-oracles/one-shot-workload-hash
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "$JAVA_REPO" show "$base:platform/libs/common/src/main/java/it/unimib/datai/nanofaas/common/model/RawJson.java" > "$probe_dir/RawJson.java"
git -C "$JAVA_REPO" show "$base:platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/json/RawJsonReader.java" > "$probe_dir/RawJsonReader.java"
javac -cp "$classpath" -d "$probe_dir/classes" "$probe_dir"/*.java "$bundle/WorkloadHashProbe.java"
cut -f2- "$bundle/recipes.tsv" | java -cp "$probe_dir/classes:$classpath" WorkloadHashProbe
