#!/bin/sh
set -eu
: "${JAVA_REPO:?Set JAVA_REPO to the Java control-plane checkout}"
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source=platform/modules/p2p-discovery/src/main/java/it/unimib/datai/nanofaas/modules/p2pdiscovery
git -C "$JAVA_REPO" archive "$base" "$source" | tar -xf - -C "$probe_dir"
{
  cat tools/java-oracles/p2p-late-ping/Probe.java.in
  sed -n '/^    private void onPong(/,/^    private byte\[\] encodeLocal(/p' "$probe_dir/$source/LatencyMonitor.java" | sed '$d'
  printf '}\n'
} > "$probe_dir/Probe.java"
javac -d "$probe_dir/classes" "$probe_dir/$source/NeighborSelector.java" "$probe_dir/$source/PeerMode.java" "$probe_dir/$source/PeerTable.java" "$probe_dir/$source/RttWindow.java" "$probe_dir/$source/Vivaldi.java" "$probe_dir/Probe.java"
java -cp "$probe_dir/classes" it.unimib.datai.nanofaas.modules.p2pdiscovery.Probe
