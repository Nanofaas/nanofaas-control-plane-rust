#!/bin/sh
set -eu
: "${JAVA_REPO:?Set JAVA_REPO to the Java control-plane checkout}"
: "${1:?Pass a classpath with Jackson core, databind and annotations}"
classpath=$1
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
module=platform/modules/offload
source=$module/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot/solver
for file in LocalProblem LocalReplicaSolver LocalSolution ReplicaCostDp SolveLimits; do
    git -C "$JAVA_REPO" show "$base:$source/$file.java" > "$probe_dir/$file.java"
done
git -C "$JAVA_REPO" show "$base:$module/src/test/resources/one-shot/reference/local-problems.json" > "$probe_dir/original.json"
cmp tools/java-oracles/one-shot-solver/results.json "$probe_dir/original.json"
javac -cp "$classpath" -d "$probe_dir/classes" "$probe_dir"/*.java tools/java-oracles/one-shot-solver/SolverProbe.java
java -cp "$probe_dir/classes:$classpath" SolverProbe "$probe_dir/original.json"
