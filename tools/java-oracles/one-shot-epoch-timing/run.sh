#!/bin/sh
set -eu
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source=platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot/coordination/EpochTiming.java
git -C ../nanofaas show "$base:$source" > "$probe_dir/EpochTiming.java"
javac -d "$probe_dir/classes" "$probe_dir/EpochTiming.java" tools/java-oracles/one-shot-epoch-timing/Probe.java
java -cp "$probe_dir/classes" Probe
