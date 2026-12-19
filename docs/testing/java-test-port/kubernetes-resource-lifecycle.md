# Provider Kubernetes, lifecycle delle risorse

La scheda copre i 23 metodi di `KubernetesResourceManagerTest`. Le
prove Rust del resource manager osservano le richieste effettive a
un’API Kubernetes simulata su loopback. Il catalogo è un confine
separato per serializzazione, pubblicazione e recupero dopo errori.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `KubernetesResourceManagerTest.provision_createsDeploymentAndService` | La registrazione crea Deployment e Service con le proprietà richieste | Equivalente per composizione · `provision_non_hpa_deletes_stale_hpa` verifica i POST. `matches_all_published_resource_builder_rows` verifica una replica iniziale e il tipo ClusterIP con le fixture Java. |
| `KubernetesResourceManagerTest.provision_serviceCreationFailure_removesNewDeployment` | Se la creazione del Service fallisce, il Deployment appena creato è rimosso | Equivalente · `provision_service_create_failure_rolls_back_only_created_deployment`. |
| `KubernetesResourceManagerTest.provision_serviceCreationFailure_preservesExistingDeployment` | Se il Service fallisce, il Deployment preesistente mantiene la sua identità | Portato al confine HTTP · `repeated_provision_and_failed_service_recreation_preserve_the_existing_deployment` verifica il PATCH sul Deployment esistente, il POST Service con errore 422 e l’assenza di un DELETE o di un nuovo POST sul Deployment. |
| `KubernetesResourceManagerTest.provision_hpaCreationFailure_removesNewServiceAndDeployment` | Se la creazione HPA fallisce, vengono rimossi Deployment e Service nuovi | Equivalente · `provision_hpa_create_failure_rolls_back_created_service_and_deployment`. |
| `KubernetesResourceManagerTest.provision_createsHpaForHpaStrategy` | HPA creato con i limiti richiesti | Equivalente · `provision_creates_missing_deployment_service_and_hpa` confronta il corpo del POST. Il corpus dei manifest fissa i limiti. |
| `KubernetesResourceManagerTest.provision_doesNotCreateHpaForInternalStrategy` | INTERNAL non crea un HPA | Equivalente · `provision_non_hpa_deletes_stale_hpa` verifica l’intera sequenza di richieste. |
| `KubernetesResourceManagerTest.provision_doesNotCreateHpaForNoneStrategy` | NONE non crea un HPA | Equivalente per composizione · il corpus `hpa-none` verifica l’assenza di oggetto da creare. Il percorso `provision_non_hpa_deletes_stale_hpa` esercita il ramo comune senza HPA. |
| `KubernetesResourceManagerTest.deprovision_deletesAllResources` | Rimozione delle tre risorse di proprietà del provider | Equivalente al confine HTTP · `deprovision_issues_only_the_three_owned_deletes_in_java_order`. |
| `KubernetesResourceManagerTest.replicaStatus_isZeroWhenDeploymentNotFound` | GET 404 restituisce zero repliche | Equivalente · `replica_status_missing_or_absent_fields_is_zero` verifica anche il target a zero. |
| `KubernetesResourceManagerTest.getReplicaStatus_readsDesiredAndReadyFromOneDeployment` | Una sola lettura fornisce target e numero di repliche pronte della stessa osservazione | Equivalente per composizione · `replica_status_observation_generation_semantics` verifica la coppia restituita. `replica_status_missing_or_absent_fields_is_zero` verifica una GET al Deployment per ciascuna lettura. |
| `KubernetesResourceManagerTest.readinessWaitsForTheDeploymentControllerToObserveTheNewTarget` | Una generazione non ancora osservata non pubblica repliche pronte | Equivalente · `replica_status_observation_generation_semantics` verifica osservazione precedente, mancante e corrente. |
| `KubernetesResourceManagerTest.provision_isIdempotent` | La seconda provision non crea un secondo Deployment | Portato al confine HTTP · `repeated_provision_and_failed_service_recreation_preserve_the_existing_deployment` verifica due provision consecutive, con un solo POST Deployment e il PATCH sulla stessa risorsa nella seconda chiamata. |
| `KubernetesResourceManagerTest.provision_updatesExistingResourcesWithoutDeletingFirst` | Deployment e Service headless esistenti sono aggiornati sul posto | Equivalente · `provision_patches_existing_resources_with_merge_patch` verifica GET/PATCH e assenza di DELETE. |
| `KubernetesResourceManagerTest.provision_updatesExistingHpaWithoutDeletingFirst` | L’HPA esistente viene aggiornato senza rimpiazzo | Equivalente · `provision_patches_existing_resources_with_merge_patch` verifica anche GET/PATCH dell’HPA. |
| `KubernetesResourceManagerTest.provision_deletesStaleHpaWhenStrategyChangesFromHpa` | Uscendo da HPA si cancella l’HPA preesistente | Equivalente al confine HTTP · `provision_non_hpa_deletes_stale_hpa` verifica il DELETE e il nome della risorsa. |
| `KubernetesResourceManagerTest.reconcile_deletesStaleHpaWhenNotHpaManaged` | Reconcile rimuove l’HPA residuo di una funzione non gestita da HPA | Equivalente · `reconcile_deletes_stale_hpa_for_non_hpa`. |
| `KubernetesResourceManagerTest.reconcile_preservesExistingDeploymentAndService` | Reconcile evita scritture sulle risorse sane e con target corretto | Equivalente · `reconcile_leaves_healthy_non_hpa_resources_unchanged` esige sole GET. |
| Regressione Java [#361](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/361) | La riconciliazione riapplica al Deployment esistente il timeout persistito | Corretto in Rust · `reconcile_reapplies_the_durable_timeout_on_an_existing_deployment` controlla il PATCH con `resourceVersion` e solo le variabili di timeout del container della funzione. `binary_kubeconfig_runs_managed_function_in_both_catalog_modes` riparte da un catalogo a 45.000 ms e da un Deployment a 30.000 ms, osserva il PATCH all’avvio e verifica che la readiness continui a proteggere il dispatch. Entrambe le prove usano API simulate su loopback. |
| `KubernetesResourceManagerTest.reconcile_createsMissingDeploymentAndService` | Reconcile crea Deployment e Service mancanti e ripristina il target | Equivalente · `reconcile_creates_missing_non_hpa_deployment_with_desired_replicas`. |
| `KubernetesResourceManagerTest.reconcile_patchesNonHpaDeploymentToDesiredReplicasIncludingZero` | Reconcile corregge il target divergente, incluso il passaggio a zero | Portato al confine HTTP · `reconcile_scales_mismatched_non_hpa_deployment` verifica due riconciliazioni sulla stessa risorsa con PUT a zero e poi a un target positivo, in quest’ordine. |
| `KubernetesResourceManagerTest.reconcile_hpaManagedLeavesReplicasAloneAndRecreatesMissingHpa` | Reconcile conserva il numero scelto dall’HPA per un Deployment esistente, ricreando l’HPA mancante | Portato · `reconcile_recreates_missing_hpa_without_resizing_existing_deployment` verifica che l’unica scrittura sia il POST dell’HPA con i limiti previsti, anche se il target passato al reconcile differisce dalle repliche attuali. |
| `KubernetesResourceManagerTest.reconcile_preservesExistingHpa` | HPA esistente rimane intatto durante il reconcile | Equivalente · `reconcile_leaves_healthy_hpa_resources_unchanged` esige sole GET. |
| `KubernetesResourceManagerTest.reconcile_failsOnMalformedPersistedNames` | Identità di catalogo mancante o vuota è respinta senza richieste a Kubernetes | Equivalente · `reconcile_rejects_invalid_persisted_names_without_io`. |
| `KubernetesResourceManagerTest.reconcile_failsOnMismatchedPersistedNames` | Nome o namespace diverso da quello di proprietà è respinto senza IO | Equivalente · `reconcile_rejects_invalid_persisted_names_without_io`. |

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider --lib kubernetes_resource
```
