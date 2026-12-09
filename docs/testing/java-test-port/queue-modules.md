# Moduli di coda async e sync

La baseline ha passato 18 casi async e 43 sync. Sono classificati 53 metodi
e quattro regole ArchUnit. Quattro esecuzioni aggiuntive sono varianti
parametriche, già rappresentate dalla riga del relativo metodo.
Il motore possiede ticket e riserve, la generazione possiede i lease e le
metriche, il profilo sync possiede l’estimatore e la manutenzione.
Le regole Java sui package sono confrontate con i [confini Rust](../../architecture/README.md).

## async-queue · AsyncQueueConfigurationTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `schedulerCapacityGenerationListener_marksDrainedQueuedExecutionAsFunctionRemoved` | Una generazione drenata conclude i ticket pendenti come rimossi | Equivalente in deleting_a_function_settles_its_pending_async_ticket_as_function_removed. |
| `concurrentRemovalRacingAdmissionNeitherThrowsNorStrandsATicket` | Rimozione e ammissione concorrenti non lasciano ticket abbandonati | Equivalente al confine del motore in remove_all_for_scan_races_admission_without_losing_or_panicking. |
| `oneHundredGenerationsOfTheSameNameReturnMetersAndDrainSetToBaselineWhileAStillActiveLeaseSurvivesUntilDrain` | Cento sostituzioni liberano serie e registrazioni mantenendo il vecchio lease fisico | Rafforzato in multiple_retired_generations_drain_independently_and_clean_up. Il test Java tiene anche una consegna sospesa; quel confine è coperto separatamente da terminal_removal_during_submit_finds_the_published_retry_and_leaves_submitting. |
| `aFailingDispatchConcludesTheQueuedExecutionAsDispatchRejectedAndReleasesTheSlot` | Una consegna fallita conclude il ticket e libera il lease | Equivalente per composizione in submit_failure_releases_the_lease_before_rejection_and_finishes_the_reservation e cap_two_dispatch_physical_refusal_is_warm_and_exhausts_retry. Il codice di errore dipende dal punto di rifiuto. |

## async-queue · AsyncQueueContextTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `AsyncQueueContextTest.publishesAWorkloadMetricsSource` | Il modulo espone dati di workload | Equivalente per struttura, le osservazioni Rust leggono registry e QueueRuntime; verifica di consumo da scaling_observations_follow_the_active_generation_and_dispatch_counter. |
| `AsyncQueueContextTest.publishesTheWorkloadContractTheConsumingModulesConditionOn` | I moduli consumatori trovano il contratto di workload della coda | Equivalente per composizione, real_queue_pressure_raises_sojourn_limit_without_completions usa il motore reale. L’autowiring Spring è specifico Java. |
| `AsyncQueueContextTest.theModuleEnqueuerIsTheOnlyOne` | Un solo enqueuer è attivo nella composizione | Equivalente per struttura con un QueueRuntime comune, verificato al confine HTTP in feature_default_profile_routes_sync_invoke_through_the_engine. |

## async-queue · PerFunctionSchedulingStrategyTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `id_isPerFunction` | Identificatore per-function | Equivalente nello snapshot HTTP in scheduler_switches_both_ways_and_null_is_a_validation_failure. |
| `turnMovesToNextFunctionAfterMaxBatchPerFunctionDispatches` | Dopo il batch massimo tocca alla funzione successiva | Equivalente in oracle_matches_all_18_java_cases e both_strategy_ordering_contracts_are_unchanged. |
| `PerFunctionSchedulingStrategyTest.blockedFunctionDoesNotHideReadyWork` | Una funzione bloccata non nasconde le altre | Equivalente in blocked_generation_is_skipped_then_selectable_without_mutation. |
| `PerFunctionSchedulingStrategyTest.removeIsIdempotentAndClearResetsState` | Rimozione idempotente e reset del turno | Equivalente in absent_remove_is_idempotent e clear_resets_identity_and_turn_bookkeeping. |
| `PerFunctionSchedulingStrategyTest.engineDelayedHeadDoesNotHideLaterReadyWork` | Un retry differito non nasconde un ticket pronto | Equivalente in delayed_tickets_stay_out_of_the_ready_index_and_promote_when_due. |

## async-queue · LifecyclePortsTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `platform/modules/async-queue/LifecyclePortsTest.schedulersDispatchWithoutTheHttpOrchestrator` | Il motore può consegnare senza l’orchestratore HTTP | Equivalente al confine Rust in one_selection_per_pass_for_both_strategies. |
| `platform/modules/async-queue/LifecyclePortsTest.queuesCannotConcludeMutableExecutions` | Le code usano il confine di lifecycle senza un record d’esecuzione mutabile | Equivalente per composizione rispetto al confine dichiarato. SchedulerEngine è generico sul payload e il dispatch usa l’adattatore concreto. |
| `platform/modules/async-queue/LifecyclePortsTest.consumersCannotAccessConcreteCapacityOwners` | I consumatori usano il contratto, non oneri interni del proprietario | Specifico dei divieti ArchUnit su package e tipi Java. Il contratto Rust distingue Lease, QueueRuntime e CapacityRegistry e i due motori di selezione. |

## sync-queue · SharedQueueSchedulingStrategyTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `id_isSharedQueue` | Identificatore shared-queue | Equivalente nell’API in scheduler_switches_both_ways_and_null_is_a_validation_failure. |
| `SharedQueueSchedulingStrategyTest.blockedFunctionDoesNotHideReadyWork` | Un gruppo bloccato non nasconde un ticket pronto | Equivalente in blocked_generation_is_skipped_then_selectable_without_mutation. |
| `readyTicketBehindAnyNumberOfBlockedTicketsIsSelectedAtOnce` | Una coda profonda di gruppi bloccati non richiede più passaggi | Equivalente in deep_blocked_heads_do_not_hide_ready_work. |
| `selectionIsGlobalFifoAcrossGenerationsAndEvaluatesEachGenerationOnce` | FIFO globale con una valutazione per generazione | Equivalente in both_strategy_ordering_contracts_are_unchanged e shared_runnable_predicate_runs_once_per_generation_per_scan. |
| `aSuccessfulScanExaminesOnlyTheHeadsOlderThanTheSelectedOne` | Una scansione di successo si ferma al primo candidato | Equivalente in deep_blocked_heads_do_not_hide_ready_work e oracolo della strategia. |
| `engineKeepsFifoOrderAcrossEmptySelectionsOnADeepQueue` | Scansioni senza esito non cambiano l’ordine | Equivalente in empty_scans_do_not_reorder_the_index. |
| `engineDispatchesRunnableWorkBehindADeepBlockedBacklogInOnePass` | Il motore raggiunge lavoro pronto dietro ticket bloccati | Equivalente per composizione tra deep_blocked_heads_do_not_hide_ready_work e one_selection_per_pass_for_both_strategies. |
| `SharedQueueSchedulingStrategyTest.removeIsIdempotentAndClearResetsState` | Rimozione ripetuta e reset dell’indice | Equivalente in absent_remove_is_idempotent e clear_resets_identity_and_turn_bookkeeping. |
| `SharedQueueSchedulingStrategyTest.engineDelayedHeadDoesNotHideLaterReadyWork` | Il differito non nasconde il pronto | Equivalente in delayed_tickets_stay_out_of_the_ready_index_and_promote_when_due. |

## sync-queue · SyncQueueContextTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `SyncQueueContextTest.publishesAWorkloadMetricsSource` | Il modulo pubblica osservazioni workload | Equivalente per struttura tramite QueueRuntime e CapacityRegistry. La prova scaling_observations_follow_the_active_generation_and_dispatch_counter esercita il consumo. |
| `SyncQueueContextTest.publishesTheWorkloadContractTheConsumingModulesConditionOn` | La coda offre i dati richiesti dai moduli consumatori | Equivalente per composizione. raising_the_configured_ceiling_dispatches_already_queued_work usa l’owner condiviso con il governor. |
| `theEngineIsCreatedWheneverAStrategyModuleIsLoaded` | Una composizione con strategia abilita il motore | Equivalente in feature_defaults_choose_the_registered_strategy_set e default_sync_route_dispatches_through_the_shared_engine. |
| `SyncQueueContextTest.theModuleEnqueuerIsTheOnlyOne` | Esiste un solo enqueuer del modulo | Equivalente per struttura con un solo QueueRuntime; provato il gateway in default_sync_route_dispatches_through_the_shared_engine. |

## sync-queue · SyncQueueEstimatorMaintenanceTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `theMaintenanceBeanPrunesAnIdleEstimatorAndStopsPruningOnceShutDown` | La manutenzione libera uno stato idle e, dopo la chiusura, non fa nuove sweep | Portato in maintenance_reaps_after_500ms_and_stops_after_join. Si leggono la mappa dell’estimatore e l’handle, e una sweep manuale prova che il campione residuo era realmente scaduto. |

## sync-queue · SyncQueueRuntimeActivationRegressionTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `enablingSyncQueueAtRuntimeDispatchesThroughTheComposedEngine` | Abilitare il gateway a caldo fa usare il motore già composto | Portato in `enabling_sync_queue_at_runtime_routes_fresh_calls_through_the_engine`. Due chiamate HTTP raggiungono la stessa funzione, prima con dispatch diretto e dopo il PATCH con un’ammissione alla coda. |

## sync-queue · SyncQueueRuntimeConfigAutoConfigurationTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `acceptsOnlyPositiveIntRetryAfterValues` | Retry-After accetta un intero positivo | Portato nel test HTTP `sync_queue_runtime_config_publishes_one_revision_for_correlated_settings`, che accetta `7.0` e rifiuta le frazioni, le stringhe e i valori oltre `i32::MAX`. |
| `durationsMustParseBePositiveAndKeepTheEstimatedWaitWithinTheQueueWait` | Le durate amministrative sono positive, ISO e ordinate | Portato nel test HTTP con durate ISO normalizzate e rifiuto delle durate nulle, negative, invertite o in sola notazione di avvio. |
| `validPatchUpdatesSourceAsOneSnapshotAndAdvancesRevision` | Un PATCH valido pubblica i cinque valori come un unico snapshot con revisione | Portato. Il test confronta il nuovo snapshot amministrativo con la lettura del namespace. |
| `invalidPatchIsRejectedLeavingStateAndRevisionUntouched` | Un PATCH invalido preserva snapshot e revisione | Portato. Il test confronta i rifiuti di validate e PATCH e verifica che la lettura complessiva resti identica. |
| `staleRevisionIsRejectedLeavingStateUntouched` | Una revisione obsoleta preserva lo snapshot | Portato. Dopo un PATCH valido, la revisione iniziale produce 409 e il nuovo snapshot resta identico. |
| `failedRestorePublishesNothingLeavingThePreviousSnapshotIntact` | Un ripristino fallito non pubblica snapshot parziale | Specifico dell’API di restore dell’estensione Java. In Rust la validazione prepara un valore tipizzato completo prima della pubblicazione in un’unica assegnazione. |

## sync-queue · SyncQueueRuntimeLifecycleTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `disablingAfterAdmissionDrainsQueuedWorkAndReactivationDispatchesAgain` | Disattivare drena il lavoro ammesso e riattivare riapre il gateway | Portato al confine HTTP · `disabling_sync_queue_at_runtime_drains_admissions_and_retries` trattiene un tentativo fisico, ammette una seconda richiesta e disabilita la coda con PATCH. Il lavoro già accodato termina dopo il rilascio del trasporto. Un secondo PATCH riattiva il gateway e una nuova invocazione termina con successo. |
| `aRemovalRejectsSyncAdmissionAndReRegistrationAcceptsItAgain` | Dopo rimozione si rifiuta l’ammissione e dopo registrazione si accetta di nuovo | Portato al router · `deleting_a_function_settles_its_pending_sync_ticket` vede 404 senza ID durante l’assenza, nessuna consegna aggiuntiva al vecchio endpoint e successo via gateway dopo la registrazione sul nuovo endpoint. L’esito vecchio resta stabile. Java verifica il rifiuto direttamente nel gateway. |
| `removalSettlesSyncAdmissionEvenAfterTheGatewayReadsTheGeneration` | Una rimozione dopo la lettura del generation ID conclude il ticket | Equivalente per composizione. stale_generation_and_disposed_engine_refuse_before_cap_metadata e remove_all_for_scan_races_admission_without_losing_or_panicking verificano il confine del motore. Resta l’interleaving della lettura nel gateway. |
| `onlyTheSyncAdmissionProfileFeedsTheEstimatorAfterRuntimeDisable` | Solo il profilo sync alimenta l’estimatore, anche con sync disabilitato | Equivalente per composizione al confine del profilo. function_profile_does_not_accumulate_sync_estimator_samples e disabled_fresh_sync_keeps_a_direct_first_attempt_and_queues_its_retry coprono profili e routing. Resta il caso disabilitato a caldo mentre un submit è in corso. |
| `retryOfAdmittedWorkIsNotAbandonedAfterRuntimeDeactivation` | Un retry già ammesso resta valido dopo disattivazione | Portato al confine HTTP · nello stesso test il callback di errore arriva dopo il PATCH di disattivazione. Il tentativo successivo mantiene l’ID di esecuzione e il chiamante riceve il successo. Il test esclude il filtro sulla stima di attesa per isolare il cambio di configurazione. |

## sync-queue · LifecyclePortsTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `platform/modules/sync-queue/LifecyclePortsTest.schedulersDispatchWithoutTheHttpOrchestrator` | Il motore può consegnare senza l’orchestratore HTTP | Equivalente al confine Rust in one_selection_per_pass_for_both_strategies. |
| `platform/modules/sync-queue/LifecyclePortsTest.queuesCannotConcludeMutableExecutions` | Le code usano il confine di lifecycle senza un record d’esecuzione mutabile | Equivalente per composizione rispetto al confine dichiarato. SchedulerEngine è generico sul payload e il dispatch usa l’adattatore concreto. |
| `platform/modules/sync-queue/LifecyclePortsTest.consumersCannotAccessConcreteCapacityOwners` | I consumatori usano il contratto, non oneri interni del proprietario | Specifico dei divieti ArchUnit su package e tipi Java. Il contratto Rust distingue Lease, QueueRuntime e CapacityRegistry e i due motori di selezione. |

## sync-queue · SyncQueuePropertiesTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `bindsConfiguredValues` | I valori della configurazione sono letti con i tipi corretti | Equivalente in sync_settings_accept_signed_and_zero_durations_and_name_invalid_ints. |

## sync-queue · SyncQueueMetricsTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `rejectionReasonsAndCapacityRemainVisibleBetweenScrapes` | Scrape successivi conservano profondità, capacità e cause di rifiuto | Equivalente in depth_refusal_uses_live_headers_and_reuses_the_refused_key e sync_metric_profiles_keep_globals_and_filter_named_series. |
| `removedNamesDoNotAccumulateInMetricLifecycleState` | I nomi rimossi non si accumulano nell’owner | Portato in sync_metric_churn_reclaims_owner_entries_without_touching_a_live_function, con mille nomi eliminati e un controllo positivo. |
| `prometheusRegistryKeepsGlobalAndPerFunctionMeters` | Lo scrape mostra serie globali e per funzione | Equivalente in sync_metric_lifecycle_removes_and_rezeros_per_function_series. |
| `removeFunctionState_removesPerFunctionMeters` | Eliminare una funzione rimuove le sue serie | Equivalente nella stessa prova HTTP e in sync_series_register_update_remove_and_rezero_without_recreation. |
| `SyncQueueMetricsTest.removedFunction_doesNotRecreateMetersUntilRegisteredAgain` | Un evento per una funzione rimossa non ricrea serie | Equivalente nella prova di churn e in sync_series_register_update_remove_and_rezero_without_recreation. |
| `reRegistrationUpdatesTheCapacityGauge` | Aggiornare la capacità mantiene una serie per il nome | Equivalente in sync_series_register_update_remove_and_rezero_without_recreation. |
| `admittedAndRejectedDoNotWaitForARegistrationInProgress` | Registrare serie non introduce attesa per i contatori | Portato per l’invariante di avanzamento · `sync_counters_progress_while_a_registration_listener_is_held` blocca il listener di riapertura di una funzione durante la sua nuova registrazione e osserva ammissione e rifiuto per un’altra prima di sbloccarlo. Java sospende la callback di un meter; Rust aggiorna contatori nel proprietario della capacità e rende uno snapshot. |
| `liveDepthReadsReservationsInsteadOfAdmissionCallbackOrder` | La profondità segue la riserva reale e non l’ordine degli eventi metrici | Equivalente per composizione in reserved_counts_include_pending_claimed_submitting_and_prune_at_zero e sync_metric_lifecycle_removes_and_rezeros_per_function_series. |

## async-queue · ArchitectureTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `does_not_depend_on_other_modules` | I moduli non dipendono da altri moduli Java | Regola specifica della struttura Gradle e SPI Java. Per Rust la separazione si verifica con composizioni Cargo e confini dei sottosistemi. |
| `does_not_depend_on_core_implementations` | Il modulo non può dipendere dalle implementazioni del core | Regola specifica della struttura Java. SchedulerEngine e gli indici sono riusati attraverso il confine e le dipendenze dichiarate in Rust. |

## sync-queue · ArchitectureTest

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `does_not_depend_on_other_modules` | I moduli non dipendono da altri moduli Java | Regola specifica della struttura Gradle e SPI Java. Per Rust la separazione si verifica con composizioni Cargo e confini dei sottosistemi. |
| `does_not_depend_on_core_implementations` | Il modulo non può dipendere dalle implementazioni del core | Regola specifica della struttura Java. SchedulerEngine e gli indici sono riusati attraverso il confine e le dipendenze dichiarate in Rust. |

## Riproduzione locale

Eseguire Gradle nella copia pulita di NanoFaaS Java alla revisione
indicata nell’inventario.

```sh
./gradlew --offline -PjavaVersion=25 :control-plane-modules:async-queue:test :control-plane-modules:sync-queue:test
```

Eseguire Cargo dalla radice di NanoFaaS Rust.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features runtime-config,async-queue,sync-queue --lib sync
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features runtime-config,async-queue,sync-queue \
  --lib multiple_retired_generations_drain_independently_and_clean_up
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features runtime-config,async-queue,sync-queue \
  --test m3_async_queue --test m3_sync_queue --test runtime_config
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features runtime-config,async-queue,sync-queue --test runtime_config \
  sync_queue_runtime_config_publishes_one_revision_for_correlated_settings
```
