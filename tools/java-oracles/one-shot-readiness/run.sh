#!/bin/sh
set -eu
: "${JAVA_REPO:?Set JAVA_REPO to the Java control-plane checkout}"
: "${1:?Pass a classpath with Jackson core, databind and annotations}"
classpath=$1
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source=platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot
git -C "$JAVA_REPO" archive "$base" "$source/auction" "$source/solver" "$source/coordination/AuctionCodec.java" "$source/actuation/ReplicaPlanActuator.java" | tar -xf - -C "$probe_dir"
{
  cat tools/java-oracles/one-shot-readiness/Probe.java.in
  sed -n '/^    private byte\[\] receiveBatch(Preparation p,String sender,AuctionCodec.Batch batch) {/,/^    private boolean send(/p' "$probe_dir/$source/actuation/ReplicaPlanActuator.java" | sed '$d'
  printf '}\n'
} > "$probe_dir/Probe.java"
javac -cp "$classpath" -d "$probe_dir/classes" "$probe_dir/$source/auction/"*.java "$probe_dir/$source/solver/"*.java "$probe_dir/$source/coordination/AuctionCodec.java" "$probe_dir/Probe.java"
java -cp "$probe_dir/classes:$classpath" Probe
