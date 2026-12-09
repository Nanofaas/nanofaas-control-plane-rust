# Offload one-shot, configurazione, profili e readiness

La scheda copre 14 metodi Java. Lo store dei profili possiede le
revisioni. L’epoch acquisisce una revisione immutabile nella
preparazione. L’attuatore pubblica soltanto assegnazioni verificate,
mentre gli eventi di controllo sono una vista paginata e limitata.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `OneShotApiTest.oldClockReportCannotRefreshHealthAndHttpRejectsInvalidProfile` | Un campione vecchio non ripristina lo stato del clock e un profilo non valido è respinto via HTTP | Equivalente per composizione · `clock_bounds_and_sample_order_match_java` e `profiles_publish_immutable_revisions_through_the_application_router`. |
| `OneShotApiTest.completeConfigurationBodyBindsStrictly` | La configurazione accetta il documento completo con tipi e intervalli precisi | Equivalente per composizione · `settings_match_the_java_controller_and_preserve_exact_numeric_anchor` confronta il decoder e `docker_one_shot_prepares_and_activates_from_http` il percorso router. |
| `OneShotApiTest.fractionalIntegerFieldsRejectWithoutInstallingProfilesOrConfig` | Input frazionario in un campo intero lascia intatta la revisione precedente | Portato per composizione · `profiles_publish_immutable_revisions_through_the_application_router` muta separatamente versione, memoria e repliche del profilo, ricalcola l’hash e verifica che la revisione resti utilizzabile. `docker_one_shot_freezes_uploaded_profile_and_app_forecast` muta versione, generazione, numero di round e capacità di memoria della configurazione e verifica l’identità dello snapshot dopo ogni rifiuto. Entrambe le API restituiscono 400 con errore generico per il documento. |
| `OneShotApiTest.endpointsThatCanWaitForAScaleLeaveTheEventLoop` | Le operazioni di scala non bloccano il thread delle richieste | Specifico dell’asserzione sui thread Reactor. Il lifecycle Rust usa task asincroni e ha prove di cancellazione durante prepare e pubblicazione. |
| `OneShotApiTest.boundedEventsRemainPagedAndCensored` | Eventi con cap rispettano cursori, pagine e flag di censura | Equivalente per composizione · `alternates_epochs_with_global_cursors_exclusive_after_eviction_and_limit`, `offload_catch_up_records_the_gap_and_censors_the_sample` e `docker_one_shot_prepares_and_activates_from_http`. |
| `OneShotConfigurationTest.configurationCannotActivateWithoutBothPorts` | La configurazione non si pubblica quando manca un requisito operativo | Equivalente al confine dello store · `publication_checks_live_capabilities_and_keeps_acquired_revisions` verifica rifiuto e snapshot vuoto. |
| `OneShotConfigurationTest.updatesAreAtomicAndFrozenSnapshotDoesNotChange` | Il conflitto di revisione non muta lo snapshot acquisito | Equivalente · `publication_checks_live_capabilities_and_keeps_acquired_revisions` verifica due aggiornamenti concorrenti e lo snapshot precedente. |
| `ServiceProfileStoreTest.measuredMultipassEvidenceMatchesOnlyItsEnvironmentAndPurpose` | Una calibrazione misurata si usa nel proprio ambiente e per lo scopo corretto | Equivalente per composizione · `matches_pinned_java_profile_uploads` e `concurrent_replacements_preserve_immutable_revision_and_validate_scope`. |
| `ServiceProfileStoreTest.syntheticEvidenceRequiresExplicitWorkflowTestOptIn` | L’evidenza sintetica richiede esplicita abilitazione | Equivalente · `concurrent_replacements_preserve_immutable_revision_and_validate_scope` confronta la stessa revisione con e senza abilitazione. |
| `ServiceProfileStoreTest.mismatchedContentHashCannotInstallAProfile` | Un hash non corrispondente non consuma la revisione | Equivalente via router · `profiles_publish_immutable_revisions_through_the_application_router` ripete l’upload valido alla stessa revisione dopo il rifiuto. |
| `ProfileEpochInputFactoryTest.pinnedInputUsesOneRevisionAndCannotUseUncalibratedReplicaRange` | Preparazione e pubblicazione mantengono la revisione acquisita e rispettano il range calibrato | Portato · `complete_epoch_uses_exact_oracle_weights_and_reaches_the_solver` congela configurazione e profilo a revisione 1 con otto repliche calibrate. Una nuova preparazione con la configurazione precedente fallisce quando il profilo scende a due. Con configurazione e profilo a revisione 2, la preparazione riesce a due e il primo input conserva revisioni, capacità e hash. |
| `ProfileEpochInputFactoryTest.eachNodeFreezesItsOwnDemandProfileAndFingerprint` | Profili locali diversi non cambiano l’identità della funzione condivisa | Portato · `nodes_freeze_distinct_local_profiles_with_the_same_function_identity` usa due store e confronta domanda CPU e hash distinti a parità di nome, generazione, immagine e forecast. |
| `ReadinessObservationTest.confirmationDeadlineKeepsPublishedSafePlanAndCloudFallback` | Un grant non confermato entro il budget non entra nel piano e resta il fallback | Equivalente per routing · `confirmation_retries_without_routing_an_unacknowledged_grant` verifica che il grant non sia instradato. I dettagli diagnostici Java restano da confrontare. |
| `ObservationSettingsTest.observationBudgetsPreserveResourcesAndRoundCount` | I budget di osservazione preservano risorse e numero di round configurati | Portato · `observation_budgets_preserve_resources_and_round_count` verifica budget operativi validi, memoria, CPU, parametri del solver, policy della funzione e otto round. Verifica anche il rifiuto delle frazioni fuori dominio. |

```sh
cargo test --locked --offline --no-default-features \
  --features offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue \
  -p nanofaas-control-plane --lib service_profiles
cargo test --locked --offline --no-default-features \
  --features offload-profile-api \
  -p nanofaas-control-plane --test offload_profile_http
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue \
  -p nanofaas-control-plane --lib offload_
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue \
  -p nanofaas-control-plane --lib docker_one_shot_freezes_uploaded_profile_and_app_forecast
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --test offload_profile_http
```
