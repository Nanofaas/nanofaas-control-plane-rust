#!/bin/sh
set -eu
: "${JAVA_REPO:?Set JAVA_REPO to the Java control-plane checkout}"
: "${1:?Pass a classpath with Jackson core, databind and annotations}"
classpath=$1
shift
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source=platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot
git -C "$JAVA_REPO" archive "$base" "$source/auction" "$source/solver" "$source/coordination/AuctionCodec.java" | tar -xf - -C "$probe_dir"
javac -cp "$classpath" -d "$probe_dir/classes" "$probe_dir/$source/auction/"*.java "$probe_dir/$source/solver/"*.java "$probe_dir/$source/coordination/AuctionCodec.java" tools/java-oracles/one-shot-auction-codec/CodecProbe.java
java -cp "$probe_dir/classes:$classpath" CodecProbe "$@"
