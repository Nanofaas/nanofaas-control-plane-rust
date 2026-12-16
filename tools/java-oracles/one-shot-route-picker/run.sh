#!/bin/sh
set -eu
: "${JAVA_REPO:?Set JAVA_REPO to the Java control-plane checkout}"
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source=platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot/routing/PlanRouter.java
{
  cat tools/java-oracles/one-shot-route-picker/Probe.java.in
  git -C "$JAVA_REPO" show "$base:$source" |
    sed -n '/^    public static final class WeightedPicker {/,/^    private static final class State {/p' | sed '$d'
  printf '}\n'
} > "$probe_dir/Probe.java"
javac -d "$probe_dir" "$probe_dir/Probe.java"
java -cp "$probe_dir" Probe
