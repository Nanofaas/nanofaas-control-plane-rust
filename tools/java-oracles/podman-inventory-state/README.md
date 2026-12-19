# Podman running state in the Java CLI adapter

The pinned Java adapter reads `podman ps --format '{{.Names}} {{.State}}'`
with tab-separated fields. Podman 4.3.1 presents a running replica as
`Up <duration> ago`. Java reports `running=false`, so the replica cannot
be adopted during recovery. Rust accepts that running form and keeps
paused and exited replicas ineligible.
[Java issue #340](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/340) ·
[Podman 4.3.1 state formatter](https://github.com/containers/podman/blob/v4.3.1/cmd/podman/containers/ps.go#L354-L374)

Use the JDK, pinned source extraction, source path and classpath from the
[Podman image ID oracle](../podman-image-id/README.md). In a disposable
Podman environment, use an already imported runtime image that stays
alive and set `PODMAN_ADAPTER` to the CLI executable.

```sh
replica=$("$PODMAN_ADAPTER" run -d --name nanofaas-echo-r1 \
  --label io.nanofaas.function=echo --label io.nanofaas.managed=true "$LOCAL_IMAGE")
test "$("$PODMAN_ADAPTER" inspect --format '{{.State.Status}}' "$replica")" = running
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/podman-inventory-state/PodmanInventoryStateProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.containerdeploymentprovider.PodmanInventoryStateProbe \
  "$PODMAN_ADAPTER"
"$PODMAN_ADAPTER" rm -f "$replica"
```

The probe observed an inventory row containing `nanofaas-echo-r1` and
`Up Less than a second ago`. The unmodified adapter reported
`running=false` for the same replica.
