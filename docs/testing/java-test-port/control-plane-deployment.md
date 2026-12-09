# Deployment del control plane

Sono mappati 47 metodi Java di `controlplane.deployment`. La baseline
locale ha eseguito 48 casi, inclusi i due parametri della prova sulla
pubblicazione del wake-up. Le prove Rust sui provider usano fixture
locali. La configurazione Java con più provider simultanei e la cache
Java dei conteggi non corrispondono direttamente a componenti Rust.

| Caso Java · `DeploymentProviderResolverTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `explicitHint_selectsMatchingProvider` | Un hint seleziona il provider richiesto | Specifico Java per scelta fra più provider a runtime. Rust seleziona il provider in build o all'avvio, con feature mutuamente esclusive |
| `explicitHint_unavailableProvider_throws` | Un'identità esplicita indisponibile non viene sostituita da un altro provider | Equivalente per identità persistita · `delete_of_restored_foreign_backend_never_calls_kubernetes` verifica via HTTP che una build Kubernetes lasci inutilizzabile il record esplicitamente marcato containerd, senza richieste a Kubernetes né modifiche al catalogo. L’hint dinamico di registrazione è un parametro del resolver Java. |
| `explicitHint_doesNotSupport_throws` | Il provider esplicito incompatibile non viene usato né sostituito | Specifico Java per contratto `supports`. Rust usa i controlli del provider selezionato. Resta da verificare la matrice di incompatibilità dei profili al confine pubblico |
| `defaultBackend_preferred` | Usare il backend configurato in assenza di hint | Equivalente per composizione · Rust usa il provider selezionato. `containerd_selector_uses_cli_precedence_without_implicit_activation` verifica l’attivazione esplicita e la precedenza CLI. `router_invokes_discovered_replica_over_http` e `verify_registration` esercitano registrazioni senza hint nei profili Kubernetes e containerd. La scelta tra due provider simultanei è specifica di Java. |
| `persistedContainerdBackend_preferred` | Recupero associato al backend persistito | Equivalente nei profili Rust · il riferimento Java chiama il resolver con hint nullo e default containerd. La selezione esplicita Rust è verificata da `containerd_selector_uses_cli_precedence_without_implicit_activation`. `verify_published_startup` prova separatamente il recupero dei record containerd, mentre `delete_of_restored_foreign_backend_never_calls_kubernetes` dimostra che la composizione Kubernetes non riassegna un record containerd. |
| `blankExplicitHint_fallsBackToDefaultBackend` | Considerare assente l'hint vuoto | Specifico Java per il parametro del resolver. Il trattamento dei dati persistiti vuoti appartiene alla suite catalogo |
| `singleProvider_selectedWhenNoHintOrDefault` | Il provider unico può gestire la registrazione | Equivalente al confine Rust · `router_invokes_discovered_replica_over_http` registra un DEPLOYMENT, pubblica il backend k8s e verifica il dispatch su un pod scoperto tramite EndpointSlice. |
| `ambiguousProviders_throwExplicitError` | Impedire selezioni ambigue | Specifico Java per selezione a runtime. Rust rifiuta in compilazione le feature con due provider; la matrice delle composizioni copre il vincolo |
| `noProviders_throwExplicitError` | Nessun provider significa errore esplicito | Scostamento documentato · la fixture M1 `register-deployment-no-endpoint` verifica il rifiuto esplicito, con 501 nella build Rust core e 503 al confine HTTP Java. |

| Caso Java · `ManagedDeploymentFallbackTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `providerAvailable_returnsProvisionResult` | Pubblicare modalità, backend e risultato del provisioning | Portato per esito · `router_invokes_discovered_replica_over_http` verifica 201, modalità richiesta ed effettiva DEPLOYMENT, backend k8s, risorse persistite coerenti e dispatch effettivo. Il risultato Rust non include un endpoint o un motivo di degradazione. Java verifica l’URL del Service restituito dal provider. |
| `noProvider_withEndpoint_degradesToPool` | Con endpoint esplicito, Java degrada DEPLOYMENT a EXTERNAL | Scostamento documentato · `register-explicit-deployment-with-endpoint` confronta 201 Java con 501 Rust nella build core |
| `noProvider_withoutEndpoint_rejectsRegistration` | Senza endpoint né provider, rifiutare la registrazione | Scostamento documentato · la fixture M1 `register-deployment-no-endpoint` mantiene distinto il 501 Rust dal 503 Java. Java verifica il rifiuto anche al confine del resolver. |
| `fallback_neverDegradesToLocal` | Il fallback non sceglie LOCAL implicitamente | Equivalente per questo vincolo · `register-explicit-deployment-with-endpoint` verifica il rifiuto Rust senza passare a LOCAL. Il fallback EXTERNAL Java è lo scostamento della riga precedente |

| Caso Java · `DeploymentWakeUpCoordinatorTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `removalFenceRejectsPausedOldPublicationAndAllowsReplacementGeneration` | Rifiutare pubblicazione dopo rimozione e consentire nuova generazione | Portato · `wake_up_publication_rejects_a_captured_target_after_removal_or_shutdown` riprende un chiamante che aveva acquisito la vecchia generazione prima del DELETE. Il risveglio e la riduzione di scala vecchi vengono rifiutati, i contatori restano a zero e solo la sostituzione scrive un target pari a uno. |
| `statePublicationIsAtomicWithRemovalAndClose` | Rimozione e shutdown impediscono pubblicazione successiva | Portato al confine del catalogo Rust · `queued_wake_up_checks_the_generation_after_a_serialized_removal` trattiene un salvataggio, accoda prima DELETE e poi un risveglio mentre la vecchia generazione è ancora attiva, e verifica che al suo turno il risveglio non pubblichi stato né contatti il provider. Dopo l’avvio della chiusura `wake_up_publication_rejects_a_captured_target_after_removal_or_shutdown` verifica `Closed` e zero lavoro residuo. `shutdown_joins_accepted_managed_work_before_provider_shutdown` verifica il drenaggio del lavoro già accettato. |
| `leaseCloseAndExpiryRemoveQueuedTasksAndReleaseOwnershipExactlyOnce` | Chiusura e timeout ritirano lavoro in coda una volta sola | Portato per esito · `each_managed_invocation_deadline_releases_only_its_readiness_wait` forza due scadenze successive, osserva la chiusura del socket posseduto da ciascuna invocazione e recupera a zero i waiter e l’input. Java verifica anche la cancellazione del task nello scheduler della lease. |
| `replacementLeaseRemovalAndCloseCannotCrossGenerationsOrLeaveTimers` | Ritirare generazioni e timer senza toccare la sostituzione | Equivalente per isolamento della generazione · `wake_up_waiters_are_counted_by_generation_and_cannot_debit_a_replacement` verifica che il rilascio del vecchio waiter non tocchi quello della sostituzione. Le prove binarie di sostituzione e SIGTERM verificano il confine HTTP e il rilascio del GET. Java osserva anche la coda timer privata del coordinatore. |
| `scaleDown_waitsForWakeUpCriticalSectionAndCannotRunAfterScaleUp` | Evitare scale-to-zero fondato su una decisione precedente al wake | Equivalente per ordine delle scritture · `wake_up_waits_for_downscale_and_rejects_an_old_sample_during_readiness` accetta il risveglio mentre il PUT a zero è sospeso e verifica la sequenza 0 → 1. Il catalogo conserva uno, respinge il campione precedente durante la transizione di readiness e permette un solo dispatch dopo la conferma. Java verifica l’ordine dei callback sotto lock. La prova non ripresenta il campione dopo il completamento della readiness. |
| `removalRetiresImmediatelyButKeepsStateUntilBlockedScaleUpDrains` | Ritiro immediato per ammissione e proprietà mantenuta fino al drenaggio | Scostamento al confine del coordinamento · `deletion_waits_for_an_accepted_wake_scale_then_retires_before_cleanup` verifica che Rust accetti il DELETE dietro il PUT sospeso e ritiri la generazione solo quando il catalogo inizia la rimozione. Java ritira la protezione del wake-up mentre il callback è ancora bloccato. Il riferimento Java chiama il coordinatore, non il DELETE HTTP. |
| `staleGenerationDownscaleNeverRunsItsCallback` | Un campione della generazione ritirata non induce mutazioni provider | Equivalente · `autoscaler_rejects_stale_catalog_observations_before_writing` controlla assenza di mutazioni dopo osservazioni superate |
| `exactOldAndReplacementExpiryCallbacksCannotCrossLeaseOwnership` | Callback vecchie non possono concludere il wake nuovo | Portato per effetto osservabile · `each_managed_invocation_deadline_releases_only_its_readiness_wait` fa scadere a turni due invocazioni dello stesso risveglio. Dopo la prima scadenza la seconda conserva la protezione; dopo la seconda i waiter tornano a zero. La terza invocazione usa un nuovo GET e il PUT di scala resta uno. Java prova i callback di due lease successive della stessa generazione. |

| Caso Java · `ReplicaStatusSnapshotTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `observe_reportsUnavailableOnAColdStartInsteadOfBlockingOnAFirstFetch` | Osservazione periodica immediata senza dati | Specifico della cache asincrona Java. Rust distingue il watch condiviso e il GET di gestione che attende il provider. Verificare separatamente i chiamanti periodici |
| `observe_walksFreshThenStaleThenUnavailableOnAControlledClock` | Transizione temporale dello snapshot | Equivalente per readiness · `readiness_refetches_at_freshness_boundary_and_expires_fallback` verifica il riuso senza GET prima dei 5 s, il riuso del valore positivo nonostante un 403 tra 5 e 20 s e il rifiuto a 20 s esatti. Java espone gli stati FRESH, STALE e UNAVAILABLE sulla cache periodica. |
| `observe_recoversAsSoonAsTheProviderAnswersAgain` | Un successo rende nuovamente disponibili i conteggi | Equivalente al confine di lettura · il provider recupera lo stato di readiness con il primo GET positivo dopo la scadenza. La prova `replica_status_shares_concurrent_reads_but_fetches_each_sequential_read` verifica anche il recupero del GET di gestione dopo 403. |
| `observe_servesFreshValueFromCacheWithoutRefetching` | Lettura periodica riusa lo snapshot fresco | Equivalente per readiness · il nuovo test confronta il numero di richieste per tre letture ripetute e per una lettura a 5 s meno 1 ms. Il GET sequenziale di gestione Rust interroga invece il provider. |
| `observe_refetchesOnlyAfterTheTtlBoundary` | Aggiornare solo oltre la soglia TTL | Equivalente per readiness · a 5 s meno 1 ms il provider non esegue GET; a 5 s esatti lo esegue. La prova Java configura la cache periodica con un TTL di 1 s e verifica la stessa regola al confine. |
| `observe_keepsLastKnownGoodWhenTheRefreshFails_neverZero` | Un errore non diventa uno zero fittizio | Equivalente per readiness · `failed_refresh_uses_previous_ready_status_until_successful_negative_observation` distingue errore da zero confermato. Il GET Rust di gestione restituisce l'errore |
| `observe_neverBlocksTheLoopOnAProviderThatDoesNotRespondWhileOthersDo` | Una funzione lenta non blocca le altre | Portato al confine del provider Rust · `replica_status_reads_for_distinct_functions_do_not_block_each_other` completa il GET della seconda funzione mentre il primo è sospeso |
| `observe_rejectsRefreshesPastTheQueueBoundInsteadOfQueueingThemOrRunningThemOnTheCaller` | Saturazione limitata senza esecuzione sul chiamante | Specifico dell'executor della cache Java. I limiti dei GET Rust vanno verificati al confine del client e della readiness |
| `rejectsInvalidLimitsAndTtl` | Validare i parametri della cache | Specifico dei parametri Java. Rust non espone la configurazione di quella cache |
| `observe_sharesOneRefreshPerFunctionGeneration` | Richieste sovrapposte condividono l'osservazione | Equivalente per letture concorrenti della generazione attiva · le prove `replica_status_shares_concurrent_reads_but_fetches_each_sequential_read` e `management_read_shares_readiness_or_takes_over_after_its_timeout` osservano un solo GET sia fra due letture di gestione sia fra readiness e gestione. |
| `repeatedInvalidateWhileAFetchIsBlockedCannotQueueUnboundedNewRefreshes` | Invalidazioni ripetute non accumulano lavoro | Equivalente per I/O · `resize_invalidates_cached_and_in_flight_positive_readiness` esegue 200 modifiche e prova altrettante letture di readiness mentre il primo GET è sospeso. I future sospesi vengono cancellati; Kubernetes osserva soltanto il primo GET e i GET di verifica delle scritture. La risposta vecchia viene scartata. Java misura anche la coda e i rifiuti dell’executor periodico. |
| `invalidatedEntriesAreRemovedSoRepeatedChurnLeavesNothingBehind` | Eliminare le osservazioni e non accumulare entry | Portato al confine del provider · `deprovision_drops_the_observed_service_records_under_name_churn` osserva mille nomi distinti e rimuove ciascun nome due volte. L’indice del provider resta vuoto e il riferimento debole al record appena ritirato non è più promuovibile. |
| `invalidate_forcesARefetchOnTheNextObservation` | Una modifica invalida il valore condiviso | Equivalente per readiness Kubernetes · `resize_invalidates_cached_and_in_flight_positive_readiness` forza un GET nuovo dopo la revisione |
| `aRemovalDuringAGetDiscardsTheAnswerAndDoesNotReinsertTheEntry` | Non pubblicare un risultato che appartiene a un record ritirato | Portato · `a_deployment_get_after_deprovision_cannot_restore_the_retired_pods` prova che l’indice resta vuoto e il riferimento alla vecchia entry scade. `replica_route_discards_a_response_from_a_replaced_generation` prova anche che il router scarta i conteggi della registrazione ritirata. [Issue Rust #4](https://github.com/Nanofaas/nanofaas-rust/issues/4) |
| `aReRegistrationUnderAnotherBackendDuringAGetDiscardsTheOldBackendsAnswer` | Escludere il risultato di una registrazione superata anche se il nome coincide | Portato per esito · `replica_route_discards_a_response_from_a_replaced_generation` sospende il GET, sostituisce la funzione sotto lo stesso nome e consegna un conteggio vecchio pari a nove. La vecchia richiesta riceve 500 senza conteggi e quella nuova vede una replica. Il passaggio tra provider nello stesso processo è specifico della composizione Java. |
| `aCompletionThatLandsAfterTheFreshnessDeadlineStillPopulatesTheCache` | Il chiamante ha una deadline indipendente dal lavoro della cache | Specifico della cache autonoma Java. La coroutine Rust che legge il provider possiede l'I/O e non popola deliberatamente lo stato dopo cancellazione |
| `refresh_alwaysFetchesFreshIgnoringTheCacheAndItsTtl` | Una lettura di gestione sequenziale interroga il provider ogni volta | Equivalente al confine Rust · `replica_status_shares_concurrent_reads_but_fetches_each_sequential_read` controlla i GET e gli esiti sequenziali |
| `refresh_releasesTheCallerAtItsDeadlineWhenTheProviderNeverAnswers` | Una fonte bloccata non trattiene indefinitamente il chiamante | Portato al confine HTTP. `replica_route_cancels_a_management_read_at_the_public_deadline` verifica 500 al limite totale di 5 s, annullamento della richiesta al provider e recupero alla chiamata successiva con `Retry-After` entro il budget. Il test Java usa 150 ms in luogo dei 5 s di default. |
| `refresh_doesNotQueueBehindTheSlowPeriodicRefreshPool` | Letture urgenti indipendenti dalla coda periodica | Specifico della coppia di executor Java. Il watch Kubernetes non usa la coda del GET di gestione. Le letture di readiness possono condividerne il lock per funzione |
| `refresh_afterAnObservationStartedAPeriodicRefreshDoesNotQueueBehindIt` | Una lettura esplicita può precedere il refresh periodico ancora in attesa | Portato al router · `replica_route_overtakes_a_periodic_read_waiting_for_a_probe_slot` occupa le otto letture periodiche su Kubernetes e osserva il GET della nona funzione tramite l’API mentre gli altri socket restano aperti. Il GET rende disponibili i conteggi 2/2. `management_read_shares_readiness_or_takes_over_after_its_timeout` verifica separatamente il caso in cui la lettura per lo stesso nome sia già in corso. |
| `refresh_failsWhenTheFreshnessExecutorIsSaturatedRatherThanRunningOnTheCaller` | Saturazione esplicita del canale urgente | Specifico dell'executor Java. Da verificare il limite al confine Rust senza aggiungere una coda parallela |
| `refresh_doesNotHandBackAValueTheGenerationGuardRejected` | Una lettura esplicita non restituisce un'osservazione della generazione ritirata | Portato · `replica_route_discards_a_response_from_a_replaced_generation` verifica il controllo della registrazione dopo il GET Kubernetes. `docker_one_shot_discards_a_probe_after_re_registration` copre il percorso Docker one-shot. |
| `close_stopsTheOwnedPoolsAndRetiresEveryEntry` | Arrestare solo il lavoro posseduto e ritirare le osservazioni | Portato per le risorse possedute · `shutdown_releases_all_tracked_service_records` verifica che l’indice si svuoti e i due record vengano liberati. `outstanding_lease_release_after_shutdown_is_safe_and_repeated_shutdown_is_idempotent` verifica la chiusura del watch e dei pool con lease ancora detenute. Coda periodica e rifiuto dopo shutdown appartengono al modello Java. |
| `close_leavesAnInjectedExecutorToItsOwner` | Non arrestare risorse iniettate di proprietà altrui | Portato per il confine di ownership · nel test con due lease, una copia del client Kubernetes detenuta all’esterno completa un GET già ricevuto dalla fixture dopo che il provider ha chiuso il watch, poi esegue un nuovo GET dopo il rilascio del provider. Java verifica lo stesso confine per l’executor iniettato. |
| `bindTo_publishesQueueActiveRejectionAgeAndDurationWithoutPerFunctionCardinality` | Pubblicare metriche della cache con cardinalità bassa | Specifico Java per telemetria di snapshot ed executor periodico · il provider Rust esporta tre gauge globali di risveglio. La prova binaria verifica tipo, nome e un solo campione privo di etichette per gauge durante l’attesa e dopo il drenaggio. Le famiglie `replica_snapshot_*` Java restano distinte. |
| `theObservationAgeGaugeIsExposedUnderTheNameTheReleaseQueries` | Nome Prometheus coerente con la query di release | Specifico Java · il riferimento conferma il nome Prometheus dell’età della cache. L’audit dei file versionati non ha trovato un consumer eseguibile nei due repository. La compatibilità di dashboard esterne resta da verificare. |

## Riproduzione

Baseline Java:

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests 'it.unimib.datai.nanofaas.controlplane.deployment.*'
```

Il riproduttore dell’[issue Rust #4](https://github.com/Nanofaas/nanofaas-rust/issues/4)
verifica la risposta pubblica su una fixture Kubernetes locale:

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,async-queue \
  --lib replica_route_discards_a_response_from_a_replaced_generation
```

La fixture sospende il vecchio GET Deployment, sostituisce la
registrazione e poi consegna la risposta vecchia con nove repliche
richieste. La regressione riproduceva un HTTP 200 con quei conteggi.
Dopo la correzione, `replica_counts` verifica sotto lock la generazione
al ritorno dal provider. La vecchia richiesta riceve `500 INTERNAL_ERROR`
senza conteggi e una nuova richiesta vede una replica. Il test è nella
suite ordinaria.

### Provider che non invia intestazioni

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue \
  --lib replica_route_cancels_a_management_read_at_the_public_deadline
```

La prova esercita il router Axum e l’I/O Kubernetes su loopback con
orologio Tokio in pausa. In assenza di intestazioni HTTP il budget totale
del GET è 5 s. Il chiamante riceve HTTP 500 `INTERNAL_ERROR` e il server
simulato osserva la chiusura della prima connessione. Alla chiamata
successiva un `Retry-After` di 1 s consente un nuovo tentativo entro il
budget e la route restituisce i conteggi aggiornati.

La route Java passa per `FunctionService.getReplicaStatus`,
`ManagedDeploymentCoordinator.getFreshReplicaStatus` e
`ReplicaStatusSnapshot.refresh`. La deadline predefinita dello snapshot
è 5 s e il test Java la configura a 150 ms. Rust applica il limite sulla
route GET. I limiti dei singoli tentativi del client restano indipendenti
e valgono anche per ripristino e autoscaler, che chiamano il provider
attraverso i propri budget.

### Metriche di snapshot e risveglio

I riferimenti Java `bindTo_publishesQueueActiveRejectionAgeAndDurationWithoutPerFunctionCardinality`
e `theObservationAgeGaugeIsExposedUnderTheNameTheReleaseQueries` verificano
il contatore delle entry, la durata, il lavoro periodico accodato,
l’etichetta `path` e il nome esportato
`replica_snapshot_observation_age_seconds_max`.

Le tre gauge Rust `deployment_wakeups_in_flight`,
`deployment_wakeup_protected_functions` e
`deployment_wakeup_tracked_generations` misurano il lifecycle del
risveglio. Il test `binary_kubernetes_wake_up_fences_later_invocations_until_current_readiness`
esegue lo scrape durante l’attesa e dopo il drenaggio e verifica un
campione senza etichette per ciascuna gauge. Il test
`basic_metrics_are_management_only_and_omit_soak_metrics` verifica
l’assenza di queste tre serie nella build core senza provider gestito.

La ricerca del nome esatto nei file versionati della baseline Java
`723b29faa5a41e9880553944f253352cd9172441` e nella copia Rust ha
trovato il meter Java, il suo test e dati storici. Al di fuori dei
dossier storici, la baseline Java contiene due file con il nome esatto
e Rust non contiene un exporter o una query eseguibile con quel nome.
Il controllo non copre dashboard esterne ai repository.
