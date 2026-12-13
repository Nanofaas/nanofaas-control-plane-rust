# Coordinamento e proprietà delle repliche

## Osservazione e mutazioni gestite

| Caso Java · `ManagedDeploymentCoordinatorTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `delegatesOperationsUsingTheTargetBackend` | Lettura, scale e rimozione raggiungono il backend registrato | Equivalente per Kubernetes · `router_invokes_discovered_replica_over_http` osserva le richieste effettive e `delete_of_restored_foreign_backend_never_calls_kubernetes` copre il backend estraneo |
| `rejectsMissingTargetValues` | Il target non può avere nome o backend assenti | Equivalente per l'invariante · il registro rifiuta nomi mancanti e blank in `malformed_null_or_missing_required_data_fails_without_changing_the_file`; `delete_of_restored_foreign_backend_never_calls_kubernetes` verifica il rifiuto lato lifecycle quando l'identità salvata non è gestita dal backend selezionato. Rust ricava il target dal record e dal provider, senza un costruttore equivalente esposto al chiamante |
| `setReplicasPersistsTargetBeforeApplyingProviderChange` | Il target nuovo è durevole prima di scrivere al provider | Portato al punto di osservazione esplicito · `replica_status_and_dispatch_remain_available_during_scale` controlla il valore salvato mentre il PUT al provider è in attesa |
| `providerFailureKeepsTheNewDurableTargetForReconciliation` | Un guasto dopo il salvataggio non perde il target desiderato | Equivalente · `router_invokes_discovered_replica_over_http` verifica il target dopo il fallimento e il retry; `startup_reconciles_saved_replica_target_and_retains_failed_sibling` prova il ripristino |
| `setReplicasSerializesWithRemovalSoItNeverScalesARemovedFunction` | Uno scale concorrente con un DELETE riuscito non raggiunge il provider | Equivalente · `router_invokes_discovered_replica_over_http` accoda la scalabilità durante il blocco del DELETE e verifica il rifiuto senza accessi a `/scale` |
| `generationAwareSetReplicasCannotMutateAReplacementRegistration` | Uno scale legato alla vecchia generazione non tocca la funzione ricreata | Equivalente · `autoscaler_rejects_stale_catalog_observations_before_writing` verifica dopo DELETE e nuova registrazione che la decisione vecchia non cambi catalogo o traffico al provider Docker |
| `observeReplicaStatus_servesOneProviderReadAcrossRepeatedReadsWithinTheTtl` · `getFreshReplicaStatus_alwaysReachesTheProvider` | Java riusa osservazioni entro TTL e offre una lettura sempre fresca | Comportamento diverso verificato · `replica_status_shares_concurrent_reads_but_fetches_each_sequential_read` verifica una sola lettura per richieste sovrapposte e distingue due letture successive. Rust non mantiene una TTL per le letture di gestione Kubernetes |
| `observeReplicaStatus_reportsUnavailableWhenTheProviderFails_neverZeroReplicas` · `observeReplicaStatus_carriesDesiredAndReadyFromTheSameProviderRead` | L'errore del provider non diventa un conteggio zero; i due valori vengono dalla stessa lettura | Portato · la prova di lettura simultanea inietta 403 e lo distingue da uno zero legittimo. Rust limita il numero dichiarato pronto al numero di endpoint raggiungibili, coperto anche da `readiness_update_changes_pool_and_replica_status` |
| `setReplicas_invalidatesTheSnapshotSoTheNextReadRefetches` | Uno scale invalida l'osservazione positiva precedente | Equivalente · `resize_invalidates_cached_and_in_flight_positive_readiness` verifica che un GET pronto, iniziato prima della scrittura, non possa confermare lo stato dopo lo scale |
| `deprovision_invalidatesTheSnapshotSoTheNextReadRefetches` · `invalidate_forcesTheNextReadToRefetch` | Rimozione e invalidazione non restituiscono l'osservazione precedente | Specifico Java per l'API di invalidazione esplicita e per la lettura diretta del target dopo rimozione. In Rust il lookup della funzione rimossa fallisce e le letture di gestione sequenziali interrogano di nuovo il provider. La revisione della readiness cambia attraverso le operazioni del provider |

## Selezione del target al dispatch

| Caso Java · `ManagedTargetResolutionTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `externalDoesNotResolveAProvider` | Un endpoint EXTERNAL viene invocato senza acquisire una replica gestita | Equivalente · `registration_survives_restart_and_dispatches` invoca l'endpoint esterno; `startup_reconciles_managed_entries_in_name_order_and_restores_external_capacity` verifica assenza di accessi al provider per la funzione EXTERNAL |
| `missingCapabilityIsDifferentFromNoCapacityForBothLocalProviders` | Distinguere provider assente da pool disponibile e saturo | Equivalente per core e Kubernetes · `experimental_refusals_precede_registration` verifica rifiuto esplicito della modalità; `router_invokes_discovered_replica_over_http` verifica saturazione con provider disponibile. Restano da confrontare le risposte delle composizioni Docker e containerd |
| `recreatedFunctionCannotReceiveAnOldGenerationsAttempt` · `generationIsCheckedAgainImmediatelyBeforeSendingAReservedTarget` | Frena la vecchia generazione anche se ha già riservato un target | Equivalente · `router_invokes_discovered_replica_over_http` chiude la generazione mentre il trasporto attende una connessione e prova che l'invio non raggiunge il backend; `delete_recreate_isolates_generation_concurrency_and_ownership` verifica capacità e completamenti della funzione ricreata |
| `dispatchDoesNotWaitForAProviderScaleInProgress` | Una replica già pronta resta acquisibile mentre uno scale è in corso | Portato per Kubernetes · `replica_status_and_dispatch_remain_available_during_scale` acquisisce la replica e marca l'invio mentre il PUT remoto è sospeso. Il test Java usa il provider locale con un mock |

## Lease, scadenze e drenaggio

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `ReplicaOwnershipTest.ownershipBlocksOtherWritersAndSurvivesExpiryUntilPositiveDrain` | Un altro proprietario non può scalare mentre il primo deve ancora completare il drenaggio | Equivalente per il controllo dello scale e il drenaggio · `docker_one_shot_recovers_an_expired_published_epoch_after_drain` verifica il rifiuto della scala manuale e il recupero del successore. Il codice HTTP del rifiuto e il PATCH durante una lease sono trattati separatamente |
| `ReplicaAdmissionOwnershipTest.onlyCurrentLeaseMayIssueAndResumeItsBoundCapability` · `ReplicaAdmissionOwnershipTest.renewalAndGenerationReplacementInvalidateOldCapabilities` · `ReplicaAdmissionOwnershipTest.staleDeploymentTargetCannotActOnTheNewRegistration` | Solo la capacità del proprietario corrente e della stessa generazione può riaprire l'ammissione | Equivalente per Docker · `docker_one_shot_pause_preserves_leases_and_rejects_stale_resume` rifiuta token di altra funzione, superati o già usati. `docker_one_shot_pause_rejects_an_old_membership_capability` e `docker_one_shot_epoch_owns_resize_through_cancellation_and_publication` verificano il cambio di appartenenza e di generazione |
| `ReplicaAdmissionOwnershipTest.leaseExpiringDuringAdmissionPauseCannotAuthorizeResumeOrAnotherOwner` · `ReplicaAdmissionExpiryTest.expiryDuringProviderResumeClosesAdmissionAndRetainsOwnership` | Una scadenza durante la transizione non autorizza la riapertura né una presa di controllo non drenata | Portato ai confini Docker e capacità · `docker_one_shot_expiry_during_catalog_save_keeps_admission_closed` trattiene il salvataggio, fa scadere la preparazione e verifica che un altro epoch debba attendere il rilascio. `status_during_admission_pause_preserves_the_retained_replica` e `replica_capacity_cannot_publish_after_the_shorter_activation_deadline` rifiutano una riapertura con preparazione scaduta e route futura. Dopo una pubblicazione valida, la route può restare aperta fino alla propria scadenza. |
| `ReplicaAdmissionOwnershipTest.unsupportedProviderCannotIssueAnAdmissionToken` | Un provider senza capacità one-shot non emette un token | Portato al confine del coordinatore Rust · `replica_status_and_dispatch_remain_available_during_scale` richiede la preparazione one-shot al provider Kubernetes, verifica il rifiuto senza ulteriori scritture e controlla che la replica ordinaria sia ancora acquisibile |
| `ReplicaLeaseDrainTest.expiredRecoveryExcludesDispatchUntilNewReadinessDespiteGovernorUpdates` | Durante recupero e nuova readiness il governor non riapre il dispatch | Portato · `docker_one_shot_recovers_an_expired_published_epoch_after_drain` modifica la concorrenza effettiva mentre il recupero è sospeso. Entrambi i livelli di ammissione restano chiusi, e solo il successore pronto produce una notifica |
| `ReplicaLeaseDrainTest.recoveryWaitsForRunningDispatchAndKeepsItsOwnershipForRetry` · `ReplicaLeaseDrainTest.recoveryBudgetExhaustedByDrainRetainsTheOldLeaseForAnotherAttempt` | Un lavoro ancora in corso impedisce la rimozione; la scadenza del tentativo conserva il controllo per un retry | Equivalente · `docker_one_shot_recovers_an_expired_published_epoch_after_drain` verifica assenza di DELETE mentre un permit è in volo e assenza di I/O Docker per il tentativo scaduto durante il salvataggio, poi recupera con lo stesso piano successore |
| `ReplicaLeaseDrainTest.failedDrainStaysPausedAndCanBeRetriedWithoutReleasingOwnership` | Il drenaggio fallito lascia chiuso il dispatch e conserva la risorsa per un retry | Equivalente · `docker_one_shot_recovers_an_expired_published_epoch_after_drain` inietta un DELETE fallito e verifica che solo il retry drenato sostituisca la replica. `docker_one_shot_epoch_keeps_failed_resize_fenced_for_retry` verifica separatamente il rilascio ripetibile dopo un resize fallito |
| `ReplicaLeaseDrainTest.explicitReleaseAlsoPausesDrainThenReturnsDispatchToOrdinaryControl` · `ReplicaLeaseDrainTest.releasingTheLeaseHandsBackTheConfiguredConcurrency` | Un rilascio esplicito drena prima di restituire la concorrenza ordinaria configurata | Portato · `docker_one_shot_epoch_keeps_failed_resize_fenced_for_retry` parte dal limite configurato 3, pubblica 2 durante la lease, rifiuta il rilascio con lavoro in volo e ripristina 3 solo dopo il drenaggio |
| `ReplicaLeaseDrainTest.obsoleteLeaseOrTargetCannotPauseTheCurrentFunction` | Un vecchio proprietario non modifica la generazione attiva | Equivalente · `docker_one_shot_pause_rejects_an_old_membership_capability` rifiuta la vecchia capacità e `docker_one_shot_epoch_owns_resize_through_cancellation_and_publication` prova che un piano precedente non riapra la funzione ricreata |
| `ZeroReadyDispatchTest.zeroReadyClosesDispatchAfterRunningWorkFinishesAndReopeningNotifiesTheScheduler` | Zero repliche chiude l'ammissione senza cancellare il lavoro in volo. Nuova readiness riattiva l'ammissione e notifica lo scheduler | Equivalente per l'invariante · `autoscaler_fences_wake_up_and_scale_to_zero_against_live_work` verifica lo zero contro il lavoro vivo e `docker_one_shot_recovers_an_expired_published_epoch_after_drain` osserva una sola notifica al momento della nuova pubblicazione |

## Retry del ripristino

| Caso Java · `FunctionRestoreRetryTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aFunctionWhoseReconcileFailedAtStartupComesBackOnceTheBackendAnswers` · `theRetryRunsOnItsOwnUntilTheFunctionIsBack` · `aFunctionDeletedWhileItWaitedIsNotBroughtBack` | Il retry automatico ripristina il record riuscito e ignora la funzione nel frattempo rimossa | Equivalente · `timed_restore_retry_recovers_survivor_without_recreating_deleted_function` fa avanzare virtualmente il timer, verifica la riapertura di una sola funzione e rilegge il catalogo |
| `aFailedListenerLeavesTheFunctionWaitingForTheNextRetry` | Fallita la pubblicazione, la funzione resta non disponibile fino al retry | Specifico Java per la catena di listener iniettata. Rust pubblica la capacità dopo il salvataggio e mantiene chiusi i record che il provider non applica, verificati da `startup_reconciles_saved_replica_target_and_retains_failed_sibling` |
| `aDeleteThatCouldNotRebuildTheDeploymentIsLeftToTheOperator` | Se il rollback del DELETE non riesce, il record resta nascosto e non viene ricreato automaticamente | Equivalente · `failed_rollback_reconcile_keeps_managed_record_hidden` verifica lo stato non disponibile, la ritenzione del record e il successivo DELETE esplicito |

[Osservazioni Kubernetes](../../../platform/modules/k8s-deployment-provider/tests/support/kubernetes_provider.rs) ·
[Lifecycle gestito](../../../platform/modules/k8s-deployment-provider/tests/support/managed_lifecycle.rs) ·
[Lease e scadenza con Docker simulato](../../../platform/modules/container-deployment-provider/tests/support/docker_lifecycle.rs).

## Rifiuti HTTP con piano one-shot pubblicato

In Java, il controller mappa `ReplicaOwnershipException` a 409
`REPLICA_CONTROL_OWNED` per PATCH della funzione e PUT delle repliche.
`FunctionControllerTest.ownedReplicaControlReturnsConflictForManualScalingAndPatch`
verifica la mappatura. `ReplicaOwnershipTest` verifica il rifiuto di scala
mentre la lease è occupata. `FunctionService.update` verifica la proprietà
della replica prima di aggiornare la funzione.

La prova Rust pubblica un piano one-shot con due repliche Docker simulate
e usa il router effettivo. Il PUT restituisce 409 `REPLICA_CONTROL_OWNED`
sia per cambiare il numero di repliche sia per richiedere quello attuale.
Il PATCH di `maxRetries` restituisce lo stesso 409. Il catalogo rimane
identico e il provider non riceve nuove richieste. Durante il drenaggio
entrambi restano bloccati. Dopo il rilascio, il PATCH salva il nuovo
valore e il PUT di scala torna a rispondere 200.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue \
  --lib docker_one_shot_epoch_keeps_failed_resize_fenced_for_retry
```

La prova usa socket locali e un runtime simulato.
