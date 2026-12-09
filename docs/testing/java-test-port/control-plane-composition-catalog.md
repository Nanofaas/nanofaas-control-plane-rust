# Composizione del core, provider e pulizia del catalogo

Sono classificati tutti i 19 metodi Java di sei classi in
`controlplane.service`. Il core e il provider Kubernetes sono composizioni
Cargo distinte. `AppState` sceglie e possiede il provider, il catalogo resta
il proprietario delle registrazioni, il registro di capacità possiede le
metriche per generazione. Il provider possiede i record dei servizi e le
relative osservazioni di readiness.

## Composizione e avvio

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `MinimalProfileBeanOwnershipTest.withoutAProviderNoThreadOwningOrchestrationIsCreated` | Il core non attiva orchestrazione Kubernetes senza provider | Equivalente per composizione · il grafo Cargo normal/build del core esclude kube e k8s-openapi. `s7_unsupported_rejections_do_not_admit_dispatch_or_mutate` verifica il rifiuto della registrazione gestita prima che abbia effetti |
| `MinimalProfileBeanOwnershipTest.withoutAProviderTheCoordinatorReadsGenerationsFromTheApplicationsCapacity` | Il dispatch core usa l'identità di generazione del registro condiviso | Equivalente al confine pubblico · `delete_recreate_isolates_generation_concurrency_and_ownership` usa il vero control plane e verifica capacità e owner distinti per la registrazione nuova e quella ritirata |
| `MinimalProfileBeanOwnershipTest.withoutAProviderTheCoordinatorIsStillPresentAndOwnsNoRefreshPool` | Catalogo e dispatch restano attivi nel core senza refresh gestito | Equivalente per composizione · `register_defaults_omissions_and_delete` e `s7_unsupported_rejections_do_not_admit_dispatch_or_mutate` esercitano catalogo e dispatch core. La creazione dell'osservatore è confinata al provider |
| `MinimalProfileBeanOwnershipTest.withoutAProviderReadinessIsImmediate` | Una funzione locale può partire senza consultare il provider | Equivalente · il ramo LOCAL di `s7_unsupported_rejections_do_not_admit_dispatch_or_mutate` registra e invoca la funzione, ricevendo l'output senza chiamate al backend del fixture |
| `MinimalProfileBeanOwnershipTest.withoutAProviderTheWakeUpControlProtectsNothing` | Il wake-up gestito non entra nel percorso senza provider | Equivalente di composizione · la stessa prova verifica rifiuto DEPLOYMENT e successo LOCAL. Le chiamate Java al guard di scale-down no-op sono una verifica del wiring Spring |
| `MinimalProfileBeanOwnershipTest.withAProviderTheFullOrchestrationIsCreatedAndReadinessIsTheGate` | Con il provider scelto, il percorso gestito attende la readiness prima di dispatchare | Equivalente · `binary_kubernetes_wake_up_fences_later_invocations_until_current_readiness` osserva il binario contro API Kubernetes e runtime su loopback |
| `MinimalProfileBeanOwnershipTest.theFunctionCatalogRemainsAvailableEitherWay` | Il catalogo serve le funzioni con e senza provider | Equivalente · `register_defaults_omissions_and_delete` nel core e `binary_kubeconfig_runs_managed_function_in_both_catalog_modes` con provider e catalogo volatile o persistente |
| `ScannedContextDeploymentWiringTest.managedOrchestrationExistsExactlyWhenAProviderDoes` | L'orchestrazione fa parte solo della composizione gestita | Equivalente di composizione · confronto dei grafi Cargo core e Kubernetes, rifiuto core in `s7_unsupported_rejections_do_not_admit_dispatch_or_mutate` e wake-up reale del binario nella fixture |
| `ScannedContextDeploymentWiringTest.thereIsExactlyOneCoordinatorAndOneReadiness` | Un solo owner gestisce readiness e osservazioni | Equivalente per struttura e comportamento · `AppState` possiede il provider selezionato. `reconcile_preserves_pool_ownership` verifica che la riconciliazione conservi lo stesso pool e riusi l'osservatore senza una seconda lista iniziale |
| `ScannedContextDeploymentWiringTest.readinessMatchesTheProfile` | La readiness dipende dalla presenza del provider | Equivalente per composizione · successo LOCAL senza I/O nel core e blocco fino a readiness nel test binario Kubernetes |
| `ScannedContextDeploymentWiringTest.theFunctionCatalogIsAvailableEitherWay` | Il catalogo è disponibile indipendentemente dal profilo | Equivalente · stesse prove del catalogo della classe precedente |
| `UnmanagedProviderOrderingTest.providerAutoConfigurationIsProcessedBeforeManagedConditionAndUnmanagedFallback` | Se il provider è selezionato, la composizione usa quello prima di pubblicare il catalogo | Equivalente al confine del binario · `listeners_open_only_after_managed_reconciliation_finishes` blocca la risposta Kubernetes durante il recupero e verifica l'ordine tra riconciliazione e apertura dei listener. La precedenza delle auto-configurazioni è specifica di Spring |

## Pulizia e limiti del profilo core

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `DirectAdmissionWithoutQueueBoundedRegressionTest.noQueueModuleStillBoundsLiveDispatchesToTheConfiguredConcurrency` | Il core diretto rispetta la concorrenza anche senza moduli di coda | Equivalente · `direct_concurrency_saturation_is_an_empty_429_without_leaks` trattiene un tentativo con limite 1, osserva esattamente un'esecuzione e un lease, verifica il 429 della seconda richiesta e il drenaggio dopo il successo della prima |
| `R8HistoryCleanupRegressionTest.removedFunctionNamesDoNotAccumulateAfterChurn` | La rimozione non accumula nomi nello stato che possiede le metriche | Portato · `deleted_function_names_do_not_accumulate_in_the_metric_owner` registra e rimuove 1.000 nomi distinti. Verifica prima della rimozione che il contatore sia popolato e dopo la rimozione che la mappa interna sia vuota. Il solo scrape non rileverebbe un nome trattenuto ma filtrato |
| `R8HistoryCleanupRegressionTest.invalidatedReplicaTargetsAreRemovedNotJustCleared` | La rimozione distrugge il record contenente l'osservazione delle repliche | Portato · `deprovision_drops_the_observed_service_records_under_name_churn` attraversa le letture e cancellazioni del client su loopback per 32 nomi distinti, controlla il campione positivo prima della rimozione, la mappa vuota e la perdita dell'ultima referenza forte. `removed_entry_callback_does_not_recreate_a_pool` copre anche un evento watch tardivo |

Il riesame DeepSeek ha richiamato il rischio di indici secondari e il caso
di riuso dello stesso nome. Le due nuove prove verificano direttamente le
mappe che possiedono metriche e osservazioni. La nuova generazione dopo
una registrazione omonima è già verificata da
`delete_recreate_isolates_generation_concurrency_and_ownership`.

## Native Image Java

| Metodo Java | Invariante Java | Decisione Rust |
| --- | --- | --- |
| `InvocationNativeHintsTest.erasedHttpResponseRetainsEveryRecordAccessorForNativeJackson` | Riflessione Jackson sugli accessor delle risposte | Escluso come test di Native Image. Il contratto JSON resta nelle suite HTTP, tra cui `failure_without_error_details_becomes_unspecified_error` |
| `InvocationNativeHintsTest.invocationRequestRecordsRetainEveryAccessorForNativeJackson` | Riflessione Jackson sugli accessor delle richieste | Escluso come test di Native Image. La decodifica Rust è verificata al confine HTTP, tra cui `invoke_preserves_the_wire_spelling_of_json_inputs` |
| `InvocationNativeHintsTest.concreteWakeUpSchedulerDestroyMethodIsInvocableInNativeImage` | Un metodo di distruzione è invocabile tramite reflection | Escluso come test di Native Image. Il lifecycle resta verificato da `shutdown_joins_accepted_managed_work_before_provider_shutdown` |
| `InvocationNativeHintsTest.erasedAdminEnvelopeIsRegisteredByANameThatResolves` | Risoluzione per nome dell'envelope amministrativo nativo | Escluso come test di Native Image. Le route e i payload amministrativi mantengono le proprie prove HTTP per feature |

## Riproduzione locale

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*MinimalProfileBeanOwnershipTest' --tests '*ScannedContextDeploymentWiringTest' \
  --tests '*InvocationNativeHintsTest' --tests '*UnmanagedProviderOrderingTest' \
  --tests '*DirectAdmissionWithoutQueueBoundedRegressionTest' --tests '*R8HistoryCleanupRegressionTest'
cargo tree --locked --offline -p nanofaas-control-plane --no-default-features \
  --edges normal,build
cargo tree --locked --offline -p nanofaas-control-plane --no-default-features \
  --edges normal,build --features k8s-deployment-provider
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib deleted_function_names_do_not_accumulate_in_the_metric_owner
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --test lifecycle_capacity --test registry_management --test openapi_routes
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue --lib kubernetes_provider
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue --test catalog_restart -- \
  binary_kubeconfig_runs_managed_function_in_both_catalog_modes \
  listeners_open_only_after_managed_reconciliation_finishes \
  binary_kubernetes_wake_up_fences_later_invocations_until_current_readiness
```

Il controllo del grafo riguarda le dipendenze normali e di build per il
target host. Le prove del provider sono abilitate anche in `cfg(test)`,
dove sono presenti dipendenze di sviluppo e fixture. Le prove di avvio
lanciano il binario con il provider selezionato. Le operazioni Kubernetes
avvengono contro un'API simulata su loopback.
