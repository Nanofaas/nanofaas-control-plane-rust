#!/bin/sh
set -eu
: "${JAVA_REPO:?Set JAVA_REPO to the Java control-plane checkout}"
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source=platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot
git -C "$JAVA_REPO" archive "$base" "$source/auction" "$source/solver" | tar -xf - -C "$probe_dir"
case "${1:-bids}" in
  bids) probe=AuctionBidsProbe ;;
  memory) probe=AuctionMemoryProbe ;;
  seller) probe=SellerRoundProbe ;;
  flows) probe=AuctionFlowProbe ;;
  *) printf 'Expected bids, memory, seller or flows\n' >&2; exit 2 ;;
esac
javac -d "$probe_dir/classes" "$probe_dir/$source/auction/"*.java "$probe_dir/$source/solver/"*.java "tools/java-oracles/one-shot-auction/$probe.java"
java -cp "$probe_dir/classes" "$probe"
