# CNI detach after a configuration change

The probe calls the pinned Java CNI adapter and the real host-local plugin.
It allocates an IP with one IPAM data directory, switches the same named
conflist to another data directory and calls detach. Java returns
successfully and leaves the original lease. The probe then restores the
conflist and verifies that a second detach releases the original address.
[Java issue #341](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/341)

Use JDK 25 and set `JAVA_ORACLE_CLASSPATH` to the three pinned CNI jars
listed in the [namespace recovery probe](../containerd-namespace-recovery/README.md),
Gson 2.11.0 and SLF4J API 2.0.20. Provide the absolute path to the
directory containing the host-local CNI executable. The plugin works on
temporary allocation files and needs no containerd daemon or root network
namespace.

```sh
set -eu
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
java -cp "$JAVA_ORACLE_CLASSPATH" \
  tools/java-oracles/containerd-cni-config-drift/ContainerdCniConfigDriftProbe.java \
  "$CNI_PLUGIN_DIRECTORY" "$fixture"
```

Observed with the original dependencies on local Linux x86_64.

```text
detachReturned=true originalIpamLeaseStillPresent=true
```
