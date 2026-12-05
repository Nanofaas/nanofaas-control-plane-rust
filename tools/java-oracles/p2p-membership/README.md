# Java P2P membership lifecycle

This oracle runs the original `PeerCluster` and `PeerClusterCodec` from
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` with ScalaCube 2.7.12. Two peers
exchange an application request after `ADDED`. The joining peer leaves
and the anchor reports `REMOVED`. A replacement identity then joins on
the exact same IP and port, and the same request succeeds. The test
checks that the departed peer is no longer visible and that both replies
preserve their UTF-8 bytes.

Three runs with JDK 25 passed in Linux user and network namespaces with
only loopback brought up. This is a Java-to-Java reference for membership
acceptance. A mixed Rust/Java join, partition recovery and failure detection
need separate runtime evidence.

The local classpath contains the modules below. The Boot 4.2.0 and Reactor
2026.0.0 BOMs select the versions of Reactor and Netty used here.

| Maven group | Artifacts | Version |
| --- | --- | --- |
| `io.scalecube` | `scalecube-cluster`, `scalecube-cluster-api`, `scalecube-transport-api`, `scalecube-transport-netty` | `2.7.12` |
| `io.projectreactor` | `reactor-core` | `3.9.0` |
| `io.projectreactor.netty` | `reactor-netty-core` | `1.4.0` |
| `org.reactivestreams` | `reactive-streams` | `1.0.4` |
| `io.netty` | `netty-buffer`, `netty-codec-base`, `netty-codec-dns`, `netty-codec-http`, `netty-codec-http2`, `netty-common`, `netty-handler`, `netty-handler-proxy`, `netty-resolver`, `netty-resolver-dns`, `netty-transport`, `netty-transport-native-unix-common` | `4.2.20.Final` |
| `org.slf4j` | `slf4j-api` | `2.0.20` |

From the Rust checkout with the Java checkout beside it, set `JARS` to
an absolute directory containing those files and put JDK 25 on `PATH`.
The commands require Linux unprivileged user and network namespaces and `ip`.

```sh
set -eu
fixture="$PWD/tools/java-oracles/p2p-membership"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
(cd "$JARS" && sha256sum --check "$fixture/dependencies.sha256")
base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
source_dir=platform/modules/p2p-discovery/src/main/java/it/unimib/datai/nanofaas/modules/p2pdiscovery
for class in PeerCluster PeerClusterCodec; do
  git -C ../nanofaas show "$base:$source_dir/$class.java" > "$scratch/$class.java"
done
javac -encoding UTF-8 -cp "$JARS/*" -d "$scratch/classes" \
  "$scratch/PeerCluster.java" "$scratch/PeerClusterCodec.java" "$fixture/PeerMembershipProbe.java"
unshare --user --map-root-user --net sh -eu -c 'ip link set lo up
  exec java -Dreactor.netty.ioWorkerCount=2 -Dio.netty.transport.noNative=true -cp "$1" \
    it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerMembershipProbe' \
  sh "$scratch/classes:$JARS/*"
```
