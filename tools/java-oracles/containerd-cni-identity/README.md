# CNI identity shared by different containerd namespaces

The pinned Java CNI adapter passes the containerd container ID directly to
CNI. The probe uses identical container IDs, separate adapter caches and
two verified Linux network namespaces. The real host-local plugin rejects
the second ADD and a DEL using the second task’s namespace releases the
first allocation.
[Java issue #342](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/342)

Use JDK 25, Linux user and network namespaces and the host-local CNI
executable. Set `JAVA_ORACLE_CLASSPATH` as in the
[configuration drift probe](../containerd-cni-config-drift/README.md).

```sh
set -eu
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
unshare --user --map-root-user --net java -cp "$JAVA_ORACLE_CLASSPATH" \
  tools/java-oracles/containerd-cni-identity/ContainerdCniIdentityProbe.java \
  "$CNI_PLUGIN_DIRECTORY" "$fixture"
```

```text
distinctNetworkNamespaces=true secondAttachRejected=true firstAllocationAfterSecondDetach=false
```
