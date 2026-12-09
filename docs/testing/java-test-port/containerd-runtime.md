# Provider containerd, adattatore runtime

La scheda copre gli 11 metodi di `ContainerdRuntimeAdapterTest`.
Il lifecycle Rust conserva i record delle repliche e il trasporto
dialoga con containerd via gRPC. Le prove OCI, CNI e gRPC verificano
confini distinti. Un test di parse non dimostra l’effettiva rimozione
di processi, snapshot e attachment di rete.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `ContainerdRuntimeAdapterTest.runUsesCniAddressAndExactResources` | L’endpoint viene dall’interfaccia CNI della replica e il runtime riceve le risorse esatte | Equivalente per composizione · `uses_first_address_on_the_requested_sandbox_interface`, `combined_request_and_limit_resources_serialize_exact_integer_keys` e `configured_cpuset_reaches_the_oci_cpu_resources`. Il percorso di lancio con daemon è esercitato da `product_launch_on_native_daemon`. |
| `ContainerdRuntimeAdapterTest.runBracketsIpv6Address` | L’URL di dispatch racchiude l’IPv6 tra parentesi quadre | Equivalente al confine CNI–URL · `containerd_brackets_ipv6_endpoint_from_a_cni_result` passa `fd00::2/64` dal parser CNI al costruttore usato dal dispatch e verifica `http://[fd00::2]:8080`. La prova locale si ferma prima della readiness HTTP e della pubblicazione. |
| `ContainerdRuntimeAdapterTest.systemdScopesAreUniquePerReplicaAndStableAfterRestart` | Le repliche usano scope distinti e il recupero mantiene l’identità | Portato al confine OCI · `containerd_systemd_scopes_are_distinct_and_survive_catalog_reload` verifica scope distinti su quattro identità produttive, anche fra socket e namespace diversi, e stabili riaprendo il record. Java deriva lo scope da ubicazione e ID replica, Rust dall’ID del tentativo persistito. Un tentativo sostitutivo riceve un nuovo scope. Nella prova nativa cgroupfs, `verify_published_startup` conferma PID e `linux.cgroupsPath` invariati via gRPC dopo il riavvio del control plane. La creazione effettiva di uno scope con driver systemd resta fuori da queste prove. |
| `ContainerdRuntimeAdapterTest.filesystemCgroupPathUsesConfiguredParentAndStableScopedLeaf` | Il cgroup filesystem usa il padre configurato e un leaf per replica | Equivalente al confine del builder · `replica_cgroups_path_distinguishes_systemd_and_cgroupfs` e `encodes_cgroup_placement_and_cpu_affinity`. |
| `ContainerdRuntimeAdapterTest.missingAddressFailsAndRemovesOwnedContainer` | Una replica senza IP fallisce e libera le proprie risorse | Portato nel test nativo · `verify_missing_cni_address` usa un `ADD` riuscito con `ips: []` durante la registrazione. Rust rileva l’assenza di IP prima di creare il task. Il `DEL` riceve lo stesso ID, la registrazione viene compensata e le due repliche preesistenti mantengono catalogo, PID e dispatch. |
| `ContainerdRuntimeAdapterTest.emptyCommandLetsImageSupplyEntrypointAndCmd` | Un comando vuoto lascia l’entrypoint e gli argomenti dell’immagine | Equivalente · `command_override_replaces_image_arguments_only_when_nonempty` verifica il documento OCI prodotto. |
| `ContainerdRuntimeAdapterTest.pullDelegatesToContainerdImageService` | Il pull va al servizio containerd con il riferimento richiesto | Equivalente · `transfer_wire_matches_the_java_oci_registry_and_unpack_request` confronta il trasferimento serializzato. |
| `ContainerdRuntimeAdapterTest.discoveryExcludesForeignAndPendingContainers` | L’osservazione della disponibilità non adotta repliche altrui o pendenti | Portato per il recupero dal catalogo · `verify_published_startup` riparte con tre task pronti nello stesso namespace. Adotta e usa solo la replica pubblicata, completa la rimozione pendente e lascia intatti PID e proprietà della replica fuori catalogo. Java include la pendente senza endpoint nel risultato del censimento. Rust completa il suo intento `Cleanup` durante il ripristino. |
| `ContainerdRuntimeAdapterTest.removeRejectsForeignContainerWithSameName` | Il nome coincidente non autorizza la rimozione di metadata esterni | Equivalente · `foreign_or_missing_metadata_is_never_deleted` verifica il confine gRPC. |
| `ContainerdRuntimeAdapterTest.removeRetriesPendingOwnedContainerEvenAfterDaemonMetadataIsGone` | Il record può autorizzare il retry delle risorse residuate dopo la sparizione dei metadata | Portato · `containerd_cleanup_retries_saved_cni_del_without_daemon_metadata` attraversa il cleanup del record pendente con metadati e task assenti nella fixture gRPC. Il primo `DEL` fallisce, preserva la ricevuta e ferma il cleanup prima degli snapshot e dei lease. Il secondo `DEL` riceve lo stesso ID CNI e il `prevResult` salvato, rimuove la ricevuta e sblocca le verifiche delle altre risorse. |
| `ContainerdRuntimeAdapterTest.availabilityChecksClientRatherThanSocketPresence` | Disponibilità del client richiede una risposta valida del daemon | Equivalente · `containerd_availability_uses_version_response_on_the_same_open_socket` verifica l’esito di due RPC `Version` sullo stesso listener Unix HTTP/2. `UNAVAILABLE` fa fallire la verifica e una risposta valida la fa riuscire. La fixture usa un servizio gRPC locale. |

La prova nativa con IP mancante usa `native-delegated.sh` con
`NANOFAAS_NATIVE_CONTROL_PLANE=1` e `NANOFAAS_NATIVE_ONE_SHOT_ROOTFS`
impostato al rootfs della fixture SDK. Servono BusyBox statico, crun con
le sue librerie, i plugin CNI e `iptables` nel PATH.
[Configurazione della fixture containerd](../../../tools/containerd-transport-probe/README.md)

Serve `protoc` sul PATH oppure il percorso del compilatore in `PROTOC`.
Per le fixture con socket Unix, usare un `TMPDIR` corto. Un alias
breve può puntare a un disco separato senza allungare il nome usato
dal socket.

Nel checkout Java di riferimento, con il JDK 25 selezionato:

```sh
./gradlew --offline --no-daemon -PjavaVersion=25 \
  -PcontrolPlaneModules=containerd-deployment-provider \
  :control-plane-modules:containerd-deployment-provider:test \
  --tests '*ContainerdRuntimeAdapterTest'
```

Nel checkout Rust:

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features containerd-deployment-provider --lib containerd
cargo test --manifest-path tools/containerd-transport-probe/Cargo.toml --locked --offline
```
