# Provider Kubernetes, validazione immagini e inventario del nodo

La scheda copre 22 metodi Java. Le prove Rust esercitano l’API Kubernetes
su loopback e non avviano Pod reali. Il provider possiede la selezione del
namespace, il resource manager possiede il Pod temporaneo riconosciuto
tramite UID e il catalogo pubblica la funzione solo dopo la validazione.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `KubernetesImageInventorySourceTest.paginatesNodesInsteadOfLoadingTheWholeClusterAtOnce` | La lista dei Node procede con pagine e token | Equivalente · `image_inventory_paginates_node_cache_and_retains_unique_references_in_order` verifica due richieste, cap e token. |
| `KubernetesImageInventorySourceTest.preservesNodeIdentityAndMarksKubeletCacheAsPartial` | Node identificabile, cache di età ignota, limite ed errore distinti | Equivalente per composizione · le prove `image_inventory_*` verificano ID, riferimenti, limite ed errore. `node_information_queries_the_existing_provider_only_when_images_are_shared` verifica PARTIAL/SOURCE_AGE_UNKNOWN al confine della pubblicazione P2P. |
| `KubernetesImageValidatorCleanupFailureTest.cleanupFailureIsReportedWithoutMaskingTheValidationFailure` | Un errore di cleanup lascia visibile l’errore originario | Scostamento noto sul fallimento della CREATE · `image_validation_create_conflict_never_deletes_the_existing_pod` copre l’assenza di DELETE senza UID riconosciuto. Dopo una creazione riconosciuta, `image_validation_cleans_up_only_the_acknowledged_pod_uid` verifica che un DELETE 409 conservi l’errore iniziale. Il messaggio diagnostico Rust non è asserito. |
| `KubernetesImageValidatorConfigurationTest.k8sBackendSelectsTheKubernetesImageValidator` | Composizione Spring del bean per backend k8s | Specifico Java · Rust include la validazione nel provider compilato con `k8s-deployment-provider`. |
| `KubernetesImageValidatorConfigurationTest.anUnsetOrCaseInsensitiveBackendStillSelectsTheKubernetesImageValidator` | La proprietà Spring omessa o con maiuscole seleziona il bean | Specifico Java · il backend del binario Rust è determinato dalla build. |
| `KubernetesImageValidatorConfigurationTest.aMissingBackendPropertySelectsTheKubernetesImageValidator` | L’assenza della proprietà abilita il bean Spring | Specifico Java · la feature Cargo non segue una proprietà Spring. |
| `KubernetesImageValidatorConfigurationTest.anotherBackendLeavesTheKubernetesImageValidatorOut` | Un backend estraneo non usa il validatore Kubernetes | Specifico per la selezione del bean. In Rust il validatore è posseduto dal provider Kubernetes e i confini Cargo sono controllati separatamente. |
| `KubernetesImageValidatorConfigurationTest.kubernetesModuleProvidesTheKubernetesImageValidator` | Il modulo pubblica il bean previsto | Specifico Java · l’implementazione Rust usa un metodo del provider privato. |
| `KubernetesImageValidatorLegacyConfigurationTest.moduleBeanOverridesCoreDefaultWhenKubernetesPropertiesPresent` | Il bean del modulo sostituisce il default del core | Specifico Java · Rust non usa un bean di fallback. |
| `KubernetesImageValidatorLegacyConfigurationTest.moduleBeanIsNotCreatedForAnotherBackend` | Il bean storico è assente per backend estranei | Specifico Java · l’assenza della dipendenza Kubernetes nel core è verificata dai controlli architetturali del workspace. |
| `KubernetesImageValidatorTest.validate_deployment_usesCreateInsteadOfCreateOrReplace` | Per il Pod temporaneo si usa POST e nessuna sostituzione | Equivalente · `image_validation_create_conflict_never_deletes_the_existing_pod` verifica che al 409 non seguano altre richieste. |
| `KubernetesImageValidatorTest.validate_deployment_createsAndDeletesValidationPodInNativeRuntime` | Il runtime costruisce e rimuove il Pod temporaneo anche nel profilo nativo | Portato al confine Rust in `image_validation_does_not_consume_a_replacement_pod_status`. Verifica POST, GET e DELETE dello stesso nome e la precondizione UID. La proprietà GraalVM è specifica di Java. |
| `KubernetesImageValidatorTest.validate_nonDeployment_skipsValidation` | Una registrazione LOCAL non accede all’API Pod | Portato · `local_registration_skips_kubernetes_image_validation` verifica che la funzione sia pubblicata in LOCAL con il provider Kubernetes attivo e zero richieste alla fixture. |
| `KubernetesImageValidatorTest.validate_whenClientProviderFails_throwsRegistryUnavailable` | Il fallimento nella risoluzione del client ha un codice specifico | Specifico del bean lazy per la risoluzione del client. In Rust il client è risolto all’avvio. Il fallimento HTTP dopo l’avvio è un altro caso e mappa l’errore Backend a 500. |
| `KubernetesImageValidatorTest.validate_whenImageNotFound_mapsToImageNotFoundError` | Manifest sconosciuto restituisce IMAGE_NOT_FOUND | Equivalente per composizione · `image_validation_cleans_up_only_the_acknowledged_pod_uid` e `provider_mutation_errors_keep_their_public_status_and_code`. |
| `KubernetesImageValidatorTest.validate_whenAuthError_mapsToAuthRequired` | Pull negato restituisce IMAGE_PULL_AUTH_REQUIRED | Portato · `image_validation_distinguishes_auth_invalid_names_and_never_pull` e il test di mapping HTTP del provider. |
| `KubernetesImageValidatorTest.validate_whenInvalidImageNameReason_mapsToNotFound` | InvalidImageName restituisce IMAGE_NOT_FOUND | Portato · `image_validation_distinguishes_auth_invalid_names_and_never_pull` e il test di mapping HTTP del provider. |
| `KubernetesImageValidatorTest.validate_usesClientNamespaceWhenPropertyIsBlank` | La proprietà bianca usa il namespace client | Portato al binario · `binary_image_validation_uses_the_client_namespace_then_default` usa il namespace di un contesto kubeconfig reale per il POST del Pod, anche quando `POD_NAMESPACE` indica un namespace diverso per le risorse del provider. |
| `KubernetesImageValidatorTest.validate_usesDefaultNamespaceWhenNoNamespaceAvailable` | Ultimo fallback sul namespace default | Portato al binario · la seconda variante di `binary_image_validation_uses_the_client_namespace_then_default` avvia il prodotto senza namespace nel contesto o nell’ambiente e osserva il POST in `default`. |
| `KubernetesImageValidatorTest.validate_pullsWithTheConfiguredImagePullPolicy` | IfNotPresent arriva al Pod temporaneo | Portato · `image_validation_does_not_consume_a_replacement_pod_status` verifica il corpo del POST. |
| `KubernetesImageValidatorTest.validate_whenImageIsAbsentUnderNeverPolicy_mapsToNotFound` | ErrImageNeverPull è terminale con Never | Portato · `image_validation_distinguishes_auth_invalid_names_and_never_pull` verifica la conclusione prima del timeout, il codice e il DELETE con UID. |
| `KubernetesImageValidatorTest.validate_trimsAndFiltersImagePullSecrets` | I riferimenti validi e ripuliti entrano nel Pod | Equivalente per composizione · `image_validation_cleans_up_only_the_acknowledged_pod_uid` verifica il Pod inviato e `imagepull-blank-trim-duplicates` nel corpus verifica l’ordine tramite il builder condiviso. |

La divergenza sulle cancellazioni dopo CREATE fallita è riprodotta
nell’[oracle del conflitto](../../../tools/java-oracles/k8s-image-validation-create-conflict/README.md).

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider --lib image_validation
```
