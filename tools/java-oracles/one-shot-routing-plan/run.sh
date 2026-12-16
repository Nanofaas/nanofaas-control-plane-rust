#!/bin/sh
set -eu
: "${JAVA_REPO:?Set JAVA_REPO to the Java control-plane checkout}"
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source=platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot
git -C "$JAVA_REPO" archive "$base" "$source/auction/Assignment.java" "$source/actuation/ActiveRoutingPlan.java" | tar -xf - -C "$probe_dir"
javac -d "$probe_dir/classes" "$probe_dir/$source/auction/Assignment.java" "$probe_dir/$source/actuation/ActiveRoutingPlan.java" tools/java-oracles/one-shot-routing-plan/Probe.java
java -cp "$probe_dir/classes" Probe
