# Provider container locale, adattatori Docker e immagini

La scheda riconcilia 49 metodi del modulo Java `container-deployment-provider`.
Il lifecycle Rust possiede le identità delle repliche. Gli adattatori
trasformano gli operandi in richieste Engine o argomenti CLI e
restituiscono i risultati al lifecycle. I test su socket finto e su
eseguibile CLI finto verificano questi confini. Il
[collaudo precedente con daemon locale](../m4-docker-release-preview.md#prova-locale-con-docker-engine-reale)
fornisce le evidenze storiche di integrazione.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `CliContainerRuntimeAdapterTest.failedRemovalKeepsPhysicalReplicaAndRetryRemovesIt` | Lo shrink conserva la replica la cui rimozione è fallita e ci riprova | Equivalente per composizione · `ordinary_scale_down_retry_keeps_confirmed_removals_and_fences_only_the_departure` verifica il lifecycle comune. `id_remove_still_present_is_incomplete` verifica l’esito CLI per la replica ancora presente. |
| `CliContainerRuntimeAdapterTest.failedDiscoveryCannotCompleteDeprovisionAndDiscardOwnership` | Una lista fallita non conclude la pulizia né perde l’identità | Equivalente per composizione · `corrected_remove_with_failed_inventory_is_incomplete` verifica la CLI. `lifecycle_cleanup_keeps_discovery_failure_even_after_tracked_removal` verifica il lifecycle. |
| `CliContainerRuntimeAdapterTest.unsuccessfulRemovalIsIdempotentOnlyAfterSuccessfulAbsenceCheck` | Dopo un errore, la rimozione è conclusa solo se la replica risulta assente | Equivalente · `id_remove_proves_absence_with_the_id_inventory` e `corrected_remove_with_failed_inventory_is_incomplete`. Rust cerca l’ID immutabile. |
| `CliContainerRuntimeAdapterTest.nameConflictNeverDeletesExistingContainer` | Un conflitto di nome non autorizza la rimozione di un altro container | Equivalente · `run_conflict_returns_an_error_without_removing` e `run_conflict_is_classified_from_stdout_diagnostics_too`. |
| `CliContainerRuntimeAdapterTest.immutableLocalImageNeverFallsBackToMutablePull` | Un ID immutabile richiede inspect esatto senza pull di un tag | Equivalente · `immutable_image_inspects_without_pull` e `immutable_image_rejects_nonmatching_or_partial_ids`. |
| `CliContainerRuntimeAdapterTest.isAvailable_returnsFalseWhenVersionCommandFails` | Un comando version fallito dichiara l’adattatore indisponibile | Equivalente · `version_failure_reports_unavailable`. |
| `CliContainerRuntimeAdapterTest.runContainer_buildsDockerCompatibleCommand` | Argomenti, risorse, ambiente e porta passano alla CLI | Equivalente sui dati · `fixture_create_preserves_the_java_launch_operands`. Il corpus registra `run -d` Java. Rust usa create/start separati e scrive l’indirizzo di bind esplicito, con recupero verificato in `cli_lifecycle_rolls_back_start_failure_then_restores_and_deletes_by_id`. |
| `CliContainerRuntimeAdapterTest.runContainer_omitsRedundantMemoryReservation` | Richiesta uguale al limite emette solo la coppia memoria/valore | Portato · `create_omits_redundant_and_unconfigured_resource_flags` confronta l’ARGV integrale. |
| `CliContainerRuntimeAdapterTest.runContainer_withoutResources_omitsResourceFlags` | Senza risorse configurate non compaiono opzioni CPU o memoria | Portato · `create_omits_redundant_and_unconfigured_resource_flags`. |
| `CliContainerRuntimeAdapterTest.pinsEveryContainerToTheSharedCoreSetWhenOneIsConfigured` | Il core set configurato è passato alla CLI | Equivalente · `strict_memory_pins_swap_and_cpuset_is_passed_through`. |
| `CliContainerRuntimeAdapterTest.leavesTheCoreSetAloneWhenNoneIsConfigured` | Senza core set il comando omette cpuset | Portato · `create_omits_redundant_and_unconfigured_resource_flags`. |
| `CliContainerRuntimeAdapterTest.runContainer_passesOwnershipLabels` | Le label del lifecycle entrano nel comando | Equivalente · `caller_supplied_ownership_labels_become_label_flags`. |
| `CliContainerRuntimeAdapterTest.listManagedContainers_returnsRunningAndStoppedOwnedReplicasWithIndexAndHostPort` | La lista conserva indice, stato e indirizzo autorizzato delle repliche di proprietà | Equivalente · `corrected_inventory_uses_untruncated_ids_and_stopped_replicas`. Rust usa ID integrali e verifica il bind. |
| `DockerJavaContainerRuntimeAdapterTest.nameConflictNeverDeletesExistingContainer` | Un conflitto Engine non manda DELETE | Equivalente · `fixture_create_conflict_never_deletes`. |
| `DockerJavaContainerRuntimeAdapterTest.immutableLocalImageUsesExactInspectionWithoutRegistryPull` | Inspect esatto per ID immutabile, senza fallback | Equivalente · `fixture_immutable_image_inspects_matching_digest_without_pull` e `fixture_immutable_image_rejects_different_digest_without_pull`. |
| `DockerJavaContainerRuntimeAdapterTest.isAvailable_returnsTrueWhenDockerPingSucceeds` | Il ping riuscito segnala Engine disponibile | Equivalente · `ping_is_unversioned_and_reports_ok`. |
| `DockerJavaContainerRuntimeAdapterTest.runContainer_createsAndStartsDockerContainer` | Create e start in ordine, con ambiente, rete, porta e risorse corretti | Equivalente · `fixture_host_binding_create_and_start_are_exact` confronta le richieste con il corpus Java e la correzione del bind. |
| `DockerJavaContainerRuntimeAdapterTest.runContainer_onDockerNetworkDoesNotPublishAHostPort` | Rete nominata con DNS container e senza porta host | Equivalente · `fixture_named_network_omits_host_publication`. |
| `DockerJavaContainerRuntimeAdapterTest.removeContainer_ignoresAnAlreadyAbsentContainer` | DELETE forzato con 404 è già completato | Equivalente · `fixture_remove_force_is_idempotent_on_404`. |
| `DockerJavaContainerRuntimeAdapterTest.runContainer_passesOwnershipLabelsToDocker` | Create Engine riceve le label del chiamante | Equivalente · `fixture_ownership_labels_are_passed_through`. |
| `DockerJavaContainerRuntimeAdapterTest.listManagedContainers_returnsRunningAndStoppedOwnedReplicasWithIndexAndHostPort` | List include anche container fermi e filtra per proprietà | Equivalente · `fixture_list_includes_stopped_owned_replicas_and_filters`. |
| `DockerJavaContainerRuntimeAdapterIntegrationTest.adapterCompletesLifecycleAgainstRealDockerEngine` | Il daemon reale esegue create, start, discover e delete | Equivalente nel collaudo storico con `scripts/test-docker-native.sh`. Le fixture correnti verificano solo il wire. |
| `DockerJavaContainerRuntimeAdapterIntegrationTest.adapterJoinsReplicaToDockerNetworkWithoutPublishingPorts` | Su rete Docker reale la replica è raggiunta senza pubblicare una porta | Equivalente nel collaudo storico su bridge nominato e a livello di richieste in `fixture_named_network_omits_host_publication`. |
| `DockerJavaContainerRuntimeAdapterIntegrationTest.creatingOccupiedNamePreservesTheOriginalDockerContainer` | L’ID del container originale sopravvive a un conflitto sul daemon | Portato su Engine reale · `native_engine_name_conflict_preserves_the_original_running_container` ottiene un conflitto e ritrova lo stesso ID in esecuzione con l’etichetta di proprietà originale. |
| `DockerJavaContainerRuntimeAdapterIntegrationTest.startsReplicasConcurrentlyOnDistinctHostPorts` | Avvii sovrapposti usano porte host diverse | Portato su Engine reale · `native_engine_publishes_six_concurrent_starts_on_distinct_host_ports` usa lo stesso adattatore e allocatore per sei avvii. L’inventario Docker conferma sei repliche in esecuzione su porte distinte. |
| `ContainerDeploymentProviderConfigurationTest.configuration_registersRuntimeAdapterAndManagedProvider` | Il profilo installa il provider container e il suo adattatore | Equivalente per composizione · `binary_docker_runs_and_restores_a_named_network_function` verifica il binario. Il registro di bean è specifico Spring. |
| `ContainerDeploymentProviderConfigurationTest.configuration_selectsDockerJavaRuntimeAdapterExplicitly` | Selezione esplicita dell’adattatore Engine e della rete | Equivalente · `binary_docker_runs_and_restores_a_named_network_function` esercita il percorso Engine, mentre `binary_docker_cli_restores_only_with_the_identified_adapter` distingue la CLI. |
| `ContainerDeploymentProviderConfigurationTest.configuration_rejectsCliNetworkBeforeAllocatingPortsOrRunningCommands` | Rete nominata e CLI sono rifiutate prima di processi e porte | Portato · `invalid_docker_startup_settings_are_rejected_before_engine_io` verifica che la combinazione con una CLI inesistente fallisca per la rete nominata, prima della risoluzione dell’adattatore e senza richieste Engine. |
| `ContainerDeploymentProviderConfigurationTest.anUnsetOrOwnBackendRegistersTheDockerImageValidator` | Spring registra il validatore con backend assente o Docker | Specifico Java · Rust esegue la preparazione immagine dentro al provider Docker compilato. |
| `ContainerDeploymentProviderConfigurationTest.k8sBackendDoesNotRegisterTheDockerImageValidator` | Comporre Kubernetes non attiva la validazione Docker | Specifico del bean Java. I profili Cargo alternativi e i controlli architetturali verificano l’isolamento Rust. |
| `ContainerDeploymentProviderConfigurationTest.strictMemoryPolicyControlsSwapWithoutChangingLegacyLimits` | Strict impone swap uguale al limite e preserva il limite di memoria | Equivalente per composizione · `strict_memory_pins_swap_to_the_positive_limit`, `strict_memory_pins_swap_and_cpuset_is_passed_through` e gli argomenti non strict in `create_omits_redundant_and_unconfigured_resource_flags` e `fixture_host_binding_create_and_start_are_exact`. |
| `ContainerDeploymentProviderConfigurationTest.strictMemoryRejectsMissingLimitBeforeAllocatingOrCreating` | Strict richiede un limite positivo prima di avviare CLI o mandare create | Equivalente al confine degli adattatori · `strict_memory_requires_a_positive_limit_before_spawn`, `strict_memory_without_a_limit_fails_before_post` e `strict_memory_with_zero_limit_fails_before_post`. Le prove non osservano direttamente l’allocatore. |
| `ContainerDeploymentProviderConfigurationTest.strictMemoryIsDisabledWhenThePropertyIsAbsent` | In assenza della proprietà si conserva il default senza swap imposto | Portato al binario · le due prove di pubblicazione e ripristino su loopback osservano `HostConfig.Memory` a 256 MiB e il campo `MemorySwap` assente nella richiesta al socket Engine simulato. |
| `DockerImageValidatorTest.validate_deployment_pullsTheImageBeforeRegistration` | Preparazione dell’immagine prima di pubblicare il deployment | Equivalente al confine provider · `named_network_provision_publishes_after_the_whole_batch` verifica il pull nella transazione di provisioning. |
| `DockerImageValidatorTest.validate_nonDeployment_skipsThePull` | Registrazione non gestita non contatta il registry Docker | Portato · `local_http_registration_does_not_contact_the_configured_docker_engine` verifica il 201 LOCAL senza nuove richieste dopo il probe iniziale. Il controllo gestito raggiunge il pull Docker per l’immagine di controllo. |
| `DockerImageValidatorTest.validate_pullFailure_isReportedAsRegistryUnavailable` | Fallimento del pull ha il codice pubblico IMAGE_REGISTRY_UNAVAILABLE | Portato. `docker_pull_failure_rolls_back_http_registration_and_allows_managed_retry` verifica 503 sia per un errore HTTP del pull sia per un errore nel flusso di una risposta 200. Dopo il recupero del registry il retry con lo stesso nome risponde 201. `docker_cli_registration_reports_pull_failure_without_creating_containers` verifica lo stesso codice per un `pull` CLI fallito e il 500 per un’ispezione digest fallita. In entrambi i percorsi falliti restano assenti container e scritture del catalogo. La risposta di pull identifica l’immagine senza esporre diagnostica del daemon. |
| `DockerImageInventorySourceTest.listsActualCacheIncludingUntaggedImagesWithoutTakingClientOwnership` | L’inventario cache include ID senza tag, segnala limite ed errori e lascia il client utilizzabile | Portato · `image_inventory_keeps_untagged_images_and_leaves_the_engine_usable` verifica il percorso Engine, gli ID privi di tag, il primo digest, i limiti, la scadenza e il ping sullo stesso client. `image_inventory_collector_reports_a_docker_cache_snapshot` verifica anche stato, scope, timestamp e propagazione dell’errore nella proiezione P2P. |
| `ImageInventoryIntegrationTest.javaAndCliReadTheRealEngineInventory` | Engine e CLI osservano lo stesso inventario dopo una mutazione reale | Portato · riferimenti Java e Rust eseguiti con Docker Engine 28.5.2 rootless su un’immagine importata localmente. `image_inventory_engine_and_cli_report_the_same_native_image_after_tagging` confronta tag e ID e rimuove l’alias del test. |
| `ImageInventoryCommandTest.drainsPipesAndRejectsOverflowWithoutHanging` | Il subprocess svuota entrambi gli stream e rifiuta output oltre il limite | Portato al confine CLI · `image_inventory_cli_preserves_untagged_rows_and_rejects_failed_output` valida l’argv, elabora le righe con 256 KiB su stderr e rifiuta stdout oltre 300 KiB. `large_stdout_and_stderr_are_drained_concurrently` resta la prova del runner sui due stream voluminosi. |
| `ImageInventoryCommandTest.enforcesDeadlineAndNonzeroExit` | Timeout e processo con exit nonzero fanno fallire l’operazione | Portato · `image_inventory_cli_enforces_the_requested_deadline` prova una scadenza reale. `image_inventory_cli_preserves_untagged_rows_and_rejects_failed_output` prova un exit nonzero dopo un output altrimenti valido. |
| `ProcessCliCommandExecutorTest.run_timeoutReturnsFailure` | Il timeout del subprocess è un errore | Equivalente al confine del runner · `deadline_covers_pipes_inherited_after_the_direct_child_exits`. |
| `EphemeralPortAllocatorTest.neverHandsOutTheSamePortTwiceInABurst` | L’allocatore non riutilizza una porta tra richieste nello stesso gruppo | Portato · `a_thousand_concurrent_loopback_draws_do_not_reuse_a_port` apre mille socket TCP effimeri su loopback attraverso l’allocatore condiviso e verifica che tutte le porte restituite siano distinte. |
| `DockerJavaRuntimeHintsTest.registerHints_exposesDockerCreateRequestToJackson` | Binding nativo del DTO create | Specifico Java · la struttura wire Rust si confronta al confine Engine. |
| `DockerJavaRuntimeHintsTest.registerHints_exposesImagePullResponseToJackson` | Binding nativo della risposta pull | Specifico Java · il parsing Rust è esercitato da `pull_error_inside_200_is_failure`. |
| `DockerJavaRuntimeHintsTest.registerHints_exposesContainerDiscoveryToJackson` | Binding nativo della lista container | Specifico Java · `fixture_list_includes_stopped_owned_replicas_and_filters` esercita il decode Rust. |
| `ImageInventoryNativeHintsTest.nativeImageInspectionCanBindOverlayStorageData` | Binding e convertitori Native Image per storage overlay | Specifico Java. |
| `ImageInventoryNativeHintsTest.nativeClientCanReadAnExistingDockerConfigurationFile` | Native Image carica configurazione Docker tramite docker-java | Specifico della composizione docker-java. Il provider Engine Rust riceve un socket Unix e la CLI esegue il proprio client locale. |
| `ImageInventoryNativeHintsTest.immutableImageInspectionModelsHaveNativeBindingMetadata` | Metadati di binding per inspect immagine | Specifico Java · l’ispezione Rust è verificata dai casi con ID immutabile. |
| `ImageInventoryNativeHintsTest.registersTheDockerImageDeserializationDto` | Il DTO inventario è registrato per la deserializzazione Native Image | Specifico Java. |

Dalla radice della copia Java fissata nell’inventario, con JDK 25.

```sh
./gradlew --offline -PjavaVersion=25 :control-plane-modules:container-deployment-provider:test
```

Dalla radice Rust.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features container-deployment-provider --lib cli_container
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features container-deployment-provider --lib docker
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features container-deployment-provider --lib cli_command
```

Le due prove native richiedono un daemon isolato. Impostare
`NANOFAAS_TEST_DOCKER_SOCKET` al percorso del socket Unix e
`NANOFAAS_TEST_DOCKER_IMAGE` all’ID immutabile di un’immagine locale
che contiene `/bin/busybox`. Le prove non eseguono pull e rimuovono
le proprie repliche al termine.

Il collaudo locale usa Docker Engine 28.5.2 rootless con RootlessKit e
VPNKit, driver `vfs`, socket e directory dati dedicati, e un'immagine
BusyBox importata localmente. Con `dockerd-rootless.sh`, selezionare
`DOCKERD_ROOTLESS_ROOTLESSKIT_NET=vpnkit` e
`DOCKERD_ROOTLESS_ROOTLESSKIT_PORT_DRIVER=builtin`.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features container-deployment-provider --lib native_engine_ -- --ignored
```
