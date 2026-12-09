# Provider Kubernetes, dispatch e composizione

Questa scheda copre gli altri 28 metodi del modulo. I test su loopback
verificano il provider e i confini HTTP del resource manager. I test
Java con oggetti ReplicaSet e Pod simulati coprono anche la relazione
tra quelle risorse e lo stato pubblicato dal Deployment. In Rust
l’osservazione legge il Deployment e gli EndpointSlice.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `K8sDeploymentProviderContextTest.publishesTheDeploymentCoordinatorTheScalerNeeds` | L’autoscaler trova il coordinatore e il provider nella composizione | Equivalente al confine funzionale · `autoscaler_skips_an_unreadable_deployment_and_scales_its_healthy_sibling` esercita il coordinatore Rust con autoscaler e provider Kubernetes insieme. |
| `KubernetesDeploymentProviderConfigurationTest.configuration_registersPropertiesAndManagedProvider` | Spring importa le proprietà e registra un provider gestito | Specifico Java · Rust costruisce il provider e legge le proprie fonti di bootstrap quando la feature è attiva. |
| `KubernetesDeploymentProviderModuleTest.autoConfigurationImportDiscoversKubernetesDeploymentProvider` | Spring scopre il provider mediante import di auto-configurazione | Specifico Java · in Rust il descrittore del modulo e le feature Cargo governano la composizione. |
| `KubernetesManagedDeploymentProviderTest.dispatchGoesToTheReadyPodsInTurn` | Il dispatch sceglie in round robin i Pod pronti | Equivalente per composizione · `round_robin_global_cap_lowered_limit_and_idempotent_release` verifica l’ordine del pool, mentre `projection_filters_ready_and_terminating_and_ignores_serving` verifica gli eleggibili. `initial_list_backends_are_acquirable_after_provision` collega watcher e pool. |
| `KubernetesManagedDeploymentProviderTest.noReadyPodMeansUnavailable` | Funzione sconosciuta o lista senza ready produce indisponibilità | Portato · `empty_initial_list_and_unknown_function_have_no_dispatch_target` verifica il rifiuto di ammissione per una funzione con lista iniziale vuota e per una funzione sconosciuta. |
| `KubernetesManagedDeploymentProviderTest.aPodThatStartsTerminatingReceivesNoNewWork` | Un endpoint terminating esce dalla selezione prima dei nuovi dispatch | Equivalente per composizione · `projection_filters_ready_and_terminating_and_ignores_serving`, `readiness_update_changes_pool_and_replica_status` e `withdrawn_endpoint_rejects_reserved_invocation_after_http_pool_wait`. |
| `KubernetesManagedDeploymentProviderTest.aFullPoolRefuses` | Un limite per Pod esaurito respinge un altro lease | Equivalente · `corrected_pool_limit_rows_match_actual_admission` esercita direttamente il provider. |
| `KubernetesManagedDeploymentProviderTest.updateSpecReappliesThePerPodLimit` | Il provider applica il cap aggiornato anche a un lease già presente | Equivalente · `failed_environment_update_keeps_new_per_pod_limit` verifica inoltre il caso di mancato aggiornamento dell’ambiente remoto. |
| `KubernetesManagedDeploymentProviderTest.updateSpecGivesThePodsTheNewTimeout` | Il nuovo timeout è scritto nell’ambiente senza alterare le repliche | Equivalente per composizione · riga `timeout-change-before-after` del corpus e `changed_environment_patches_only_env_and_preserves_concurrent_changes` per il PATCH limitato all’ambiente. |
| `KubernetesManagedDeploymentProviderTest.updateSpecLeavesTheDeploymentAloneWhenThePodEnvironmentIsUnchanged` | Valori identici evitano scritture e rollout | Equivalente · `unchanged_environment_makes_one_get_and_no_patch`. |
| `KubernetesManagedDeploymentProviderTest.deletingTheLastSliceMakesDispatchUnavailable` | L’ultima cancellazione svuota dispatch e readiness | Portato al confine del provider · `deleting_the_last_slice_withdraws_dispatch_and_readiness` parte con un endpoint ammesso, consegna il DELETE e verifica indisponibilità e readiness zero con Deployment ancora a una replica pronta. |
| `KubernetesManagedDeploymentProviderTest.theReadyCountNeverIncludesAPodTheDispatchHasDropped` | La readiness non pubblica più un Pod quando il pool lo ha ritirato | Portato · `deleting_the_last_slice_withdraws_dispatch_and_readiness` campiona l’ammissione e il conteggio usato da `replica_status` durante il refresh attivato dal DELETE dell’ultimo EndpointSlice. Il pool è già vuoto e il conteggio è zero prima della pubblicazione finale. Rimuovendo la pubblicazione anticipata, il campione vale uno e la prova fallisce. |
| `KubernetesManagedDeploymentProviderTest.readyReplicasCountPodsTheDispatchCanReach` | Il numero di ready è limitato agli endpoint disponibili per il dispatch | Equivalente al confine del provider · `readiness_update_changes_pool_and_replica_status` mantiene due ready nel Deployment e osserva una sola replica pronta nel provider. |
| `KubernetesManagedDeploymentProviderTest.aPodTheDeploymentNoLongerCountsIsNotReadyWhileItsSliceLags` | EndpointSlice in ritardo non basta se il Deployment segnala zero ready | Equivalente · `resize_invalidates_cached_and_in_flight_positive_readiness` e `failed_refresh_uses_previous_ready_status_until_successful_negative_observation` verificano l’invalidazione e la successiva osservazione negativa. |
| `KubernetesManagedDeploymentProviderTest.reconcileAdoptsBackendsAlreadyInTheStore` | Il reconcile adotta un endpoint già presente nel watcher | Portato al confine del provider · `reconcile_preserves_pool_ownership` parte con Deployment, Service e EndpointSlice esistenti. Il primo reconcile permette di acquisire subito l’endpoint elencato. Il secondo conserva la lease, con un solo list/watch e nessuna scrittura. |
| `KubernetesManagedDeploymentProviderTest.theLastOfTwoQuickSliceChangesWins` | Due eventi ravvicinati lasciano visibile il secondo endpoint | Portato al confine del provider · `readiness_update_changes_pool_and_replica_status` consegna due MODIFIED consecutivi sullo stesso flusso e verifica readiness a uno e ammissioni ripetute solo sull’ultimo endpoint. |
| `KubernetesManagedDeploymentProviderTest.deprovisionStopsDispatch` | Il successo del DELETE rimuove risorse e dispatch | Equivalente per composizione · `partial_deprovision_keeps_pool_then_successful_retry_removes_it` e `deprovision_issues_only_the_three_owned_deletes_in_java_order`. |
| `KubernetesManagedDeploymentProviderTest.aFailedDeprovisionKeepsTheFunctionDispatchable` | Dopo DELETE parziale Java continua a servire la funzione | Deviazione approvata D23 al confine API · `api_partial_delete_blocks_patch_and_invocation_until_delete_retry`. Il provider conserva internamente il pool fino alla pulizia. |
| `KubernetesManagedDeploymentProviderTest.aWatcherThatCannotStartLeavesNoResources` | Un errore all’avvio del watcher precede qualsiasi scrittura | Equivalente · `watcher_failure_precedes_resource_writes`. |
| `KubernetesManagedDeploymentProviderTest.aWatcherThatCannotStartLeavesReconcileUntouched` | L’errore all’avvio del watcher non modifica gli oggetti da riconciliare | Portato · `watcher_failure_precedes_resource_writes` verifica che anche reconcile fallisca dopo la sola richiesta EndpointSlice, prima di accedere al Deployment o al Service esistente. |
| `KubernetesManagedDeploymentProviderTest.provisionNoLongerPublishesAServiceUrl` | Provision pubblica l’identità e i nomi delle risorse senza URL Service | Equivalente · `initial_list_backends_are_acquirable_after_provision` verifica i campi della risposta e l’endpoint ottenuto dal pool. |
| `KubernetesManagedDeploymentProviderTest.reconcileScalesToThePersistedReplicaTarget` | Il reconcile riporta il Deployment al target durevole | Equivalente · `startup_reconciles_saved_replica_target_and_retains_failed_sibling` verifica recupero del target e isolamento del fallimento. |
| `KubernetesManagedDeploymentProviderTest.reportsTheK8sBackendForDeploymentFunctions` | Una funzione gestita è riconosciuta e riporta il backend Kubernetes | Equivalente al confine del risultato · `initial_list_backends_are_acquirable_after_provision` verifica backend e modalità DEPLOYMENT. |
| `MockK8sDeploymentReplicaSetFlowTest.reconcileRecreatesAServiceThatIsNotHeadless` | Reconcile sostituisce un Service con ClusterIP non headless | Equivalente al confine HTTP · `reconcile_replaces_non_headless_service`. |
| `MockK8sDeploymentReplicaSetFlowTest.provisionReplacesAServiceThatIsNotHeadless` | Provision aspetta l’assenza del Service e poi ne crea uno headless | Equivalente · `provision_replaces_non_headless_service_after_absence`. |
| `MockK8sDeploymentReplicaSetFlowTest.reconcileLeavesAHeadlessServiceAlone` | Con un Service headless esistente reconcile evita scritture | Equivalente · `reconcile_leaves_healthy_non_hpa_resources_unchanged` verifica le sole GET. |
| `MockK8sDeploymentReplicaSetFlowTest.deploymentReplicaSetPodFlow_updatesReadyReplicasAndScaling` | Il target e la readiness seguono la scala e lo stato osservato | Equivalente per composizione al confine Rust · `set_replicas_follows_accepted_fabric8_wire` verifica la scala, `replica_status_observation_generation_semantics` verifica l’osservazione. I controller ReplicaSet/Pod del mock Java sono fuori dal provider Rust. |
| `MockK8sDeploymentReplicaSetFlowTest.deploymentWithZeroMinReplicas_scalesToOneAndReportsReadyStatus` | Un Deployment iniziale a zero può ricevere target uno e diventare pronto | Equivalente per composizione · le prove di [riattivazione](control-plane-wake-up.md) e `hpa-internal` nel corpus coprono zero, scala e readiness. La simulazione dei controller Kubernetes appartiene al test Java. |

Eseguire Gradle nella copia pulita di NanoFaaS Java alla revisione
indicata nell’inventario.

```sh
./gradlew --offline -PjavaVersion=25 :control-plane-modules:k8s-deployment-provider:test
```

Eseguire Cargo dalla radice di NanoFaaS Rust.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider --lib kubernetes
```
