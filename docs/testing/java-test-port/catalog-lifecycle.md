# Catalogo e lifecycle delle funzioni

## Contratti delle mutazioni durevoli

| Caso Java · `FunctionCatalogMutationContractTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `puttingAnEqualRecordDoesNotRewriteTheCatalog` | Una pubblicazione identica non produce un secondo salvataggio, e il record è ancora leggibile al riavvio | Portato per la mutazione idempotente · `patch_survives_restart_and_a_noop_patch_does_not_rewrite_the_file` verifica che un PATCH effettivo sostituisca il file, che uno identico conservi inode e contenuto e che il record sopravviva al riavvio. Il POST duplicato ha un contratto di conflitto distinto |
| `settingTheCurrentDesiredReplicaCountIsACompleteNoOp` | Uno scale identico a quello già applicato non riscrive il catalogo e non interroga il provider | Portato · `replica_route_accepts_zero_and_persists_the_requested_count` ripete lo scale a zero. Il guasto di salvataggio predisposto viene consumato soltanto dallo scale successivo con valore diverso. Entrambi lasciano invariati file e traffico verso Deployment e Scale |
| `patchingOnlyCurrentValuesDoesNotWriteOrNotifyDependents` | Un PATCH identico non ripubblica gli effetti di lifecycle | Portato · `managed_patch_commits_durable_spec_before_failed_remote_apply` distingue il retry dell'applicazione pendente dal no-op dopo l'applicazione. Il no-op conserva la generazione, evita il traffico verso il provider e lascia il guasto di scrittura predisposto al PATCH con un nuovo valore. Il listener Java è verificato tramite mock nella suite originale |
| `providerFailureKeepsThePersistedDesiredTargetForRestartReconciliation` | Un guasto dopo il salvataggio non perde il target desiderato e il riavvio lo riapplica | Equivalente per il Kubernetes simulato · `router_invokes_discovered_replica_over_http` verifica il target salvato immediatamente dopo il 500. `startup_reconciles_saved_replica_target_and_retains_failed_sibling` prova il riallineamento al target salvato durante il ripristino |
| `scalePersistenceFailureDoesNotConfirmOrCallTheProvider` | Se il salvataggio fallisce, lo scale è rifiutato, il catalogo precedente resta intatto e il provider non riceve comandi | Equivalente · `router_invokes_discovered_replica_over_http` inietta un guasto di salvataggio prima dell'applicazione, verifica 503, catalogo intatto e assenza di accessi a `/scale` |
| `providerFailureInvalidatesTheVolatileObservation` | Un guasto di scala rende inutilizzabile l'osservazione precedente | Portato al confine HTTP Kubernetes · `router_invokes_discovered_replica_over_http` osserva prima due repliche desiderate, poi un 500 di scala con target tre già persistito. Il GET successivo interroga il Deployment e restituisce quattro repliche desiderate e una pronta, quella raggiungibile. Il test Java verifica l’invalidazione chiamando un mock della cache. |
| `patchProviderFailureIsReportedAfterTheNewDesiredSpecIsDurable` | Se il provider fallisce dopo PATCH, il nuovo spec è già persistito | Equivalente · `managed_patch_commits_durable_spec_before_failed_remote_apply` verifica il valore salvato e il retry idempotente della modifica pendente |
| `removeProviderFailureLeavesTheExistingSnapshotWithoutRewritingIt` | Un guasto durante DELETE preserva il record durevole necessario al recupero | Deviazione approvata per la cancellazione parziale D23 · `restart_after_partial_delete_reconciles_the_saved_registration` conserva i byte del catalogo, blocca l'uso del record nel processo corrente e verifica il recupero al riavvio. `api_partial_delete_blocks_patch_and_invocation_until_delete_retry` prova la risposta 409 e il retry. Le prove simulano rimozioni parziali effettive |
| `concurrentDurableUpdatesAreBothPresentAfterReload` | Mutazioni concorrenti su nomi distinti sopravvivono entrambe al riavvio | Equivalente per l'esito durevole · `simultaneous_distinct_registrations_both_survive_restart` avvia due POST concorrenti, ferma il processo e verifica entrambe le funzioni nel nuovo processo. Il contatore di scritture del mock Java non è un vincolo dell'esito |

[Lifecycle con provider simulato](../../../platform/modules/k8s-deployment-provider/tests/support/managed_lifecycle.rs) ·
[Persistenza e riavvio](../../../platform/control-plane/app/tests/catalog_restart.rs) ·
[Decisione D23](../../reviews/2026-12-03-kubernetes-partial-deprovision.md).

Per Docker one-shot, `docker_one_shot_epoch_keeps_failed_resize_fenced_for_retry`
verifica che il GET pubblico risponda 500 dopo una scala fallita e ancora
pendente. La risposta non espone conteggi e la lettura non contatta né il
daemon Docker simulato né il runtime HTTP. Il retry e la pubblicazione
del piano riaprono il dispatch. La prova riguarda lo stato transitorio
one-shot. [Fixture Docker](../../../platform/modules/container-deployment-provider/tests/support/docker_lifecycle.rs)

Per containerd, la prova nativa `verify_scaling` trattiene una ricevuta
CNI e fa fallire la scala a zero. Il catalogo conserva il target zero e
l’identità della replica in rimozione. Dopo il ripristino della ricevuta,
il GET restituisce una replica ancora tracciata e zero pronte. Il retry
completa la rimozione e il test conferma che il task è assente.
[Fixture containerd](../../../platform/modules/containerd-deployment-provider/tests/support/containerd_scaling.rs)

## Formato del file e IO

| Caso Java · `FunctionCatalogTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `missingCatalogLoadsEmpty` | File mancante equivale a catalogo vuoto | Equivalente · `missing_catalog_loads_empty` |
| `savesSchemaAndLoadsFunctionsInNameOrder` | Scrive schema 1 e legge i record in ordine di nome | Portato per l'asserzione esplicita sullo schema · `roundtrip_is_deterministic_and_sorted_by_name` verifica anche determinismo e valori completi dei record |
| `explicitResourcesSurviveRegistryRestart` · `loadsLegacyValidationPropertyAndRewritesOnlyResourceConfiguration` | Risorse esplicite restano intatte, mentre la proprietà di validazione legacy viene assorbita e omessa in scrittura | Portato per il secondo caricamento · `arbitrary_precision_resources_and_legacy_validation_flag_survive_load` rilegge l'output corrente senza la proprietà legacy e lo confronta con il record originale caricato, preservando anche il decimale `0.050` |
| `legacyValidationPropertyCannotBypassResourceLimits` | Il flag legacy non permette una richiesta superiore al limite | Equivalente · `legacy_true_flag_does_not_bypass_catalog_resource_validation` richiede un errore `InvalidFunction` sulla funzione attesa |
| `rejectsUnknownResourceConfiguration` | Una proprietà risorse sconosciuta rifiuta il catalogo | Portato sul percorso di caricamento · `malformed_null_or_missing_required_data_fails_without_changing_the_file` include il campo Java `limit` non riconosciuto; `ignoring_the_legacy_property_does_not_allow_unknown_resource_settings` copre anche il binding del DTO |
| `rejectsUnsupportedSchemaAndDuplicateOrInvalidFunctions` · `rejectsDuplicateOrInvalidFunctionsWhenLoading` | Rifiuta schema incompatibile, duplicati e record invalidi senza alterare la copia precedente | Equivalente in lettura e per duplicati. Portato per la scrittura non valida in `invalid_function_on_save_preserves_the_previous_catalog`. Prove precedenti in `rejects_duplicate_names_on_load_and_save` e `malformed_null_or_missing_required_data_fails_without_changing_the_file` |
| `rejectsMalformedOrUnreadableCatalog` | Distingue il catalogo malformato dal file che non si può leggere | Equivalente per JSON malformato; portato per l'errore IO in `unreadable_catalog_path_is_an_io_failure`. Rust prova una directory al posto del file per ottenere un errore di lettura anche se eseguito con privilegi elevati |
| `moveFailureCleansTempFileAndPreservesOldCatalog` | Un rename fallito lascia intatto il target precedente ed elimina il temporaneo | Equivalente · `pre_rename_failure_preserves_the_existing_target_and_cleans_the_temporary` usa lo stesso caso di una directory non vuota al posto del file |
| `savesPrivatePermissionsWhenPosixIsAvailable` | Il file e la directory creata hanno permessi 0600 e 0700 | Equivalente · `missing_parents_are_created_and_only_new_directories_are_hardened` verifica entrambi i permessi su Unix; `existing_parent_permissions_are_not_changed` preserva le directory già esistenti |

[Prove del catalogo](../../../platform/control-plane/app/src/core/catalog/catalog.rs) ·
[Binding delle risorse](../../../platform/control-plane/app/tests/catalog_resource_review.rs).

## Ripristino del control plane

| Caso Java · `FunctionCatalogRestorerTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `emptyCatalogPerformsNoWork` | Nessun lavoro di riconciliazione o callback per catalogo vuoto | Equivalente per il provider · `replica_routes_reject_missing_and_external_functions_without_provider_io` avvia stato con catalogo assente e un provider configurato e verifica l'assenza di richieste anche dopo la registrazione EXTERNAL. Rust installa capacità per i soli record attivi |
| `marksRestoreGateReadyAfterSuccessfulRun` | Dopo il ripristino il control plane accetta traffico | Equivalente · `registration_survives_restart_and_dispatches` riparte dal catalogo salvato, attende il server e invoca la funzione ripristinata |
| `processesFunctionsInNameOrder` · `nonManagedRecordsReplayListenersWithoutProviderCalls` | Le funzioni gestite sono riconciliate in ordine per nome e la funzione non gestita viene installata senza contattare il provider | Portato · `startup_reconciles_managed_entries_in_name_order_and_restores_external_capacity` parte con ordine inverso nel file, osserva le richieste effettive e verifica la capacità della funzione EXTERNAL |
| `restoresExactBackendBeforeReplacingCatalogAndReplayingListeners` | Usa il backend salvato e il target già noto, poi aggiorna il catalogo prima di esporre lo stato | Portato per l'avvio con Kubernetes · `startup_reconciles_managed_entries_in_name_order_and_restores_external_capacity` adotta i Deployment esistenti senza modifiche remote, conserva il target zero e verifica il catalogo dopo l'avvio. `startup_fails_if_the_reconciled_catalog_cannot_be_saved` osserva la riconciliazione e il rifiuto di costruire lo stato in caso di fallimento del salvataggio |
| `missingBackendDegradesThatFunction` | Funzione indisponibile nel runtime, record preservato per recupero, nessun invio al provider sbagliato | Equivalente · `unavailable_managed_record_survives_unrelated_save_and_cannot_dispatch` e `delete_of_restored_foreign_backend_never_calls_kubernetes` verificano riserva del nome, rifiuto HTTP e assenza di richieste al backend estraneo |
| `reconcileErrorDegradesThatFunction` | Un errore di riconciliazione conserva il record ma esclude la funzione dalle esecuzioni | Equivalente · `startup_reconciles_saved_replica_target_and_retains_failed_sibling` prova la discordanza dei riferimenti salvati e il recupero del fratello sano. `timed_restore_retry_recovers_survivor_without_recreating_deleted_function` copre il retry dopo il rifiuto del provider |
| `listenerErrorEscapesRun` | Un errore sincrono di un listener applicativo interrompe l'avvio | Specifico Java · Rust costruisce la capacità dai record attivi prima di pubblicare lo stato, senza la catena Spring di listener di registrazione iniettati dal test |
| `reconcileReturningChangedBackendIsKeptUnreconciled` · `reconcileReturningDegradedExecutionModeIsKeptUnreconciled` | Il provider non può cambiare identità del backend o modalità effettiva di un record di recupero | Portato per i confini Rust · `delete_of_restored_foreign_backend_never_calls_kubernetes` verifica l’isolamento al confine di scelta del backend. Kubernetes restituisce un’identità e una modalità fisse. Containerd conserva backend e modalità del record selezionato e il suo codec rifiuta una diversa identità runtime. `docker_recovery_never_republishes_a_saved_deployment_as_external` conserva il record incoerente come indisponibile, senza richieste Engine, e avvia la funzione sana. `restart_adopts_and_deletes_a_legacy_catalog_identity` esercita una modalità omessa |
| `finalSnapshotErrorEscapesRun` | Se il salvataggio finale del ripristino fallisce, lo stato non viene pubblicato | Portato · `startup_fails_if_the_reconciled_catalog_cannot_be_saved` rende la directory leggibile e non scrivibile, verifica la riconciliazione prima del rifiuto, il tipo di errore e il contenuto originale intatto. Richiede Unix ed esecuzione senza privilegi di root |

## Visibilità del registro e record di recupero

| Caso Java · `FunctionRegistryPersistenceTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `constructorRestoresCatalogSnapshot` | Nuovo runtime rende visibile il record salvato | Equivalente · `registration_survives_restart_and_dispatches` |
| `failedSaveDoesNotPublishMutation` | Un errore di scrittura lascia visibili soltanto le mutazioni già confermate | Equivalente · `pre_rename_failure_preserves_previous_bytes_and_visible_state` verifica POST, PATCH e DELETE attraverso il processo e il filesystem |
| `mutationsSurviveRestartIncludingReplacementAndRemoval` | Mutazione e cancellazione restano dopo il riavvio | Equivalente sulle operazioni pubbliche · `patch_survives_restart_and_a_noop_patch_does_not_rewrite_the_file` e `deleted_function_is_absent_after_restart`. L'upsert interno Java può sostituire l'immagine, che l'API Rust tratta come immutabile in PATCH |
| `managedDesiredReplicasDefaultsAndPersistsZeroWhileNonManagedIsNull` | Default gestito dal minimo, zero esplicito conservato, non gestito senza target | Portato per zero e non gestito nello stesso snapshot in `startup_reconciles_managed_entries_in_name_order_and_restores_external_capacity`. Il calcolo del minimo sul catalogo è esercitato da `deployment_metadata_defaults_and_full_recovery_fields_roundtrip` |
| `unrelatedCommitRetainsDetachedFunctionForRecoveryAndRollback` | Un commit estraneo preserva il record riservato per recupero e rollback | Portato per il caso di rimozione parziale D23 · `completing_one_pending_removal_preserves_other_recovery_records` conferma che un commit estraneo preservi due record pendenti fino al rispettivo retry. Il rollback dopo errore di scrittura è provato separatamente da `failed_delete_save_reconciles_with_fresh_generation_and_fences_old_permit` |
| `committingOneRemovalRetainsOtherDetachedRecoveryRecords` | Completare una rimozione non perde il record pendente di un'altra funzione | Portato · `completing_one_pending_removal_preserves_other_recovery_records` usa due rimozioni parziali seguite da retry separati e verifica catalogo e lookup dopo ciascun passaggio |
| `failedRemovalCommitRetainsRecoveryAndAllowsMemoryRollback` | Il guasto di salvataggio del DELETE conserva il record e consente il recupero | Equivalente per l'esito · `failed_delete_save_reconciles_with_fresh_generation_and_fences_old_permit` verifica contenuto durevole e ripristino con una generazione nuova, in modo che le esecuzioni vecchie non possano usare la capacità ripristinata |

## Risoluzione della specifica

| Caso Java · `FunctionSpecResolverTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `resolve_fillsDefaultsForNullFields` · `resolve_keepsRuntimeModeUnsetToPreserveImageDefault` | Applica i default del server e DEPLOYMENT, preservando la scelta del runtime dell'immagine | Portato · `omitted_fields_use_the_configured_defaults_and_explicit_fields_win` verifica anche collezioni vuote e runtime assente al confine del resolver. `registration_uses_all_four_configured_defaults_and_explicit_values_win` conferma i default configurati via processo |
| `resolve_preservesExplicitValues` · `resolve_preservesOffloadPolicy` · `resolve_carriesOverEveryRecordComponent` | Ogni campo esplicito, inclusi offload, risorse e segreti, sopravvive alla risoluzione e al passaggio al catalogo | Portato · `resolver_carries_every_explicit_field_into_the_catalog_spec` popola tutti i campi del DTO e confronta l'intera specifica risultante |
| `resolve_deploymentMode_defaultScaling` · `resolve_deploymentMode_partialScalingConfig` | DEPLOYMENT omesso o parziale riceve strategia INTERNAL, limiti, metrica e modalità predefiniti | Da allineare · `deployment_autoscaler_requires_explicit_internal_strategy` riproduce lo scostamento. Il registro Rust esclude dall'autoscaler le configurazioni senza `strategy: INTERNAL` esplicito, anche se il resolver le valida assumendo quella strategia |
| `resolve_nonDeploymentMode_scalingPassedThrough` | LOCAL e EXTERNAL conservano la configurazione di scalabilità ricevuta | Equivalente per il valore · `external_scaling_config_is_kept_as_supplied` e `resolver_carries_every_explicit_field_into_the_catalog_spec`. L'identità dell'oggetto verificata in Java è specifica di quella rappresentazione |
| `resolve_deploymentScalingRejectsMinReplicasGreaterThanMaxReplicas` · `resolve_deploymentScalingRejectsNegativeReplicaBounds` · `resolve_deploymentScalingRejectsMaxReplicasBelowOne` · `resolve_internalScalingRejectsUnsupportedMetricTypes` | Il resolver rifiuta i tre limiti invalidi e una metrica INTERNAL sconosciuta con la diagnosi attesa | Portato · `resolver_rejects_invalid_replica_bounds_and_unsupported_metrics` riproduce i quattro input direttamente al confine del resolver, compreso il minimo negativo normalmente rifiutato prima dall'API |
| `resolve_staticPerPod_defaultsMissingTargetTo2` · `resolve_staticPerPod_clampsInvalidMinMaxAndTarget` | DEPLOYMENT statico usa il target 2 quando assente e normalizza una richiesta con estremi incoerenti | Da allineare · `deployment_static_per_pod_uses_unresolved_targets` collega risoluzione al calcolo effettivo. Il target Rust ricade su 1 se assente e un target esplicito non viene ricondotto al massimo del blocco STATIC_PER_POD |

I casi `RegistryDefaultsConfigurationTest.registersNoOpImageValidatorWhenMissing`
e `RegistryDefaultsConfigurationTest.doesNotOverrideExplicitImageValidator`
verificano la risoluzione dei bean Spring. Sono specifici Java. Rust
seleziona la validazione immagini al confine del provider. Le prove
`registration_rejects_image_validation_conflict_and_keeps_catalog_unchanged`
e `register_defaults_omissions_and_delete` verificano rispettivamente il
provider Kubernetes e il percorso EXTERNAL del core.

## Mutazioni concorrenti

| Caso Java · `FunctionServiceConcurrencyTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `register_withSameName_onlyOneSucceeds` · `register_existingFunction_returnsEmpty` | Una sola registrazione vince. Un duplicato successivo non sovrascrive i campi del vincitore | Portato · `duplicate_registration_is_atomic_under_concurrency` distingue le richieste per immagine, confronta l'intero record con la risposta del vincitore e ripete la prova dopo un altro 409 |
| `register_withDifferentNames_allSucceed` | Le registrazioni simultanee con nomi diversi non si perdono | Equivalente · `simultaneous_distinct_registrations_both_survive_restart` verifica i due successi, i due record e il riavvio. La serializzazione globale Rust mantiene l'invariante del catalogo |
| `registerAndRemove_sameName_areSerialized` | Un DELETE concorrente attende la pubblicazione e rimuove la funzione appena registrata | Portato · `same_name_delete_waits_for_provisioning_before_removing_the_committed_function` sospende il provider, verifica l'accodamento del DELETE e osserva una sola creazione e cancellazione |
| `register_deploymentNotVisibleUntilProvisioningProducesFinalSpec` | Il registro non espone il DEPLOYMENT prima del completamento del provider | Portato · la stessa prova verifica l'assenza del record, della lista e del file prima dello sblocco, quindi i riferimenti finali al Service e al namespace nella risposta. Kubernetes Rust seleziona la replica dal pool anziché salvare il Service come URL di dispatch |
| `remove_hidesFunctionWhileTeardownIsInProgress` · `remove_persistsDeleteOnlyAfterTeardownCompletes` · `setReplicas_doesNotScaleFunctionWhileTeardownIsInProgress` | Durante la rimozione il record non è visibile, la copia durevole rimane, lo scale concorrente non raggiunge il provider | Portato · `router_invokes_discovered_replica_over_http` osserva il catalogo prima e dopo lo sblocco del DELETE e verifica il rifiuto dello scale accodato senza chiamate a `/scale` |
| `failedRemovalWithUnrelatedCommitKeepsDurableCatalog` | Un errore nel DELETE non perde il record mentre un'altra mutazione avanza | Equivalente per la persistenza · `completing_one_pending_removal_preserves_other_recovery_records` combina rimozioni parziali e registrazione estranea. D23 conserva il record e richiede retry esplicito; `failed_delete_save_reconciles_with_fresh_generation_and_fences_old_permit` verifica il rollback di un errore di scrittura |

`FunctionOperationLocksTest.withLock_releasesLockEntriesWhenDone` e
`FunctionOperationLocksTest.withLock_serializesCallsForTheSameFunction`
verificano rispettivamente il rilascio degli oggetti di lock Java e la
serializzazione per nome. La prova Rust equivalente per la serializzazione
è `same_name_delete_waits_for_provisioning_before_removing_the_committed_function`.
Per il rilascio delle risorse Rust,
`sequential_mutations_do_not_retain_completed_tasks_without_test_cleanup`
verifica che il coordinatore elimini i task conclusi senza pulizia manuale.
Il coordinatore Rust possiede una coda condivisa e non istanzia lock per nome.

[Riproduzione delle differenze di scalabilità](resolver-scaling-difference.md) ·
[Resolver](../../../platform/control-plane/app/src/core/catalog/resolve.rs) ·
[Mutazioni gestite](../../../platform/modules/k8s-deployment-provider/tests/support/managed_lifecycle.rs) ·
[Registrazione concorrente](../../../platform/control-plane/app/tests/registry_management.rs).

## Servizio di gestione e capacità

| Caso Java · `FunctionServiceManagedDeploymentTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `register_providerBackedDeployment_persistsMetadataAndEndpoint` | Registra modalità, backend e target di una funzione gestita | Equivalente per identità e metadati · `same_name_delete_waits_for_provisioning_before_removing_the_committed_function` verifica la risposta di registrazione con backend Kubernetes, Service e namespace. `startup_reconciles_managed_entries_in_name_order_and_restores_external_capacity` prova il riferimento durevole. L'indirizzo di dispatch Kubernetes è risolto dal pool Rust, mentre Java asserisce l'URL fornito dal mock |
| `replicaStatusReadDoesNotWaitForAScaleInProgress` | La lettura delle repliche prosegue mentre lo scale è sospeso | Portato · `replica_status_reads_provider_while_the_scale_write_is_pending` blocca il `PUT /scale` nel provider e verifica i conteggi restituiti prima di sbloccare la scrittura |
| `register_withoutProviderAndWithEndpoint_degradesToPoolAndPersistsReason` | Java consente il fallback da DEPLOYMENT a EXTERNAL con un URL esplicito, conservando il motivo | Comportamento diverso · `experimental_refusals_precede_registration` verifica il rifiuto 501 del core Rust, che richiede una modalità esplicita per l'esecuzione EXTERNAL. Rimane il caso Java del resolver/provider che accetta il fallback, da confrontare nelle composizioni gestite |
| `remove_usesEffectiveProviderForDeprovision` | Il DELETE usa il provider selezionato al momento della registrazione | Equivalente · `same_name_delete_waits_for_provisioning_before_removing_the_committed_function` osserva il DELETE sul provider che ha creato la funzione. `delete_of_restored_foreign_backend_never_calls_kubernetes` controlla il caso negativo di backend diverso |
| `listenerFailure_rollsBackUsingProvisioningProvider` | Se la pubblicazione fallisce dopo il provisioning, il provider ripulisce e la funzione non appare | Equivalente per rollback del provisioning · `catalog_size_refusal_compensates_provisioned_resources` provoca un fallimento reale di persistenza, osserva la compensazione sul provider e controlla che il registro rimanga vuoto. L'eccezione del listener applicativo è specifica di Java |
| `remove_catalogFailure_reconcilesExactPersistedBackend` | Dopo errore di persistenza del DELETE, riconcilia gli oggetti salvati con il backend e il target esatti | Equivalente · `failed_delete_save_reconciles_with_fresh_generation_and_fences_old_permit` verifica il recupero sul provider effettivo e isola la capacità precedente |
| `update_ofADeploymentFunction_pushesTheNewSpecToItsBackend` · `update_ofANonDeploymentFunction_touchesNoBackend` | PATCH gestito aggiorna il provider; PATCH esterno non lo contatta | Equivalente · `mixed_managed_external_mutations_serialize_across_gated_provider_io` aggiorna entrambe le funzioni verificando il traffico verso il Deployment e i due record persistiti |

`CoreCapacityRegistrationTest.coreAloneTracksUpdatesAndRemovalWithoutOldTasksResettingTheGovernor`
copre la capacità di una singola incarnazione e l'isolamento al riutilizzo
del nome. In Rust, `capacity_patch_counts_existing_physical_work_in_the_same_incarnation`
verifica l'aggiornamento della capacità della stessa funzione e
`delete_recreate_isolates_generation_concurrency_and_ownership` verifica
che il completamento vecchio non liberi capacità della nuova funzione.

`FunctionNotFoundExceptionTest.defaultConstructor_hasNoMessage` e
`FunctionNotFoundExceptionTest.functionNameConstructor_includesFunctionNameInMessage`
sono specifici della rappresentazione interna dell'eccezione JVM.
Il confine HTTP Rust è verificato da `register_defaults_omissions_and_delete`
e `replica_routes_reject_missing_and_external_functions_without_provider_io`.

## Cancellazione parziale D23

| Caso Java · `FunctionServicePartialDeprovisionTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `partialDeprovision_holdsThePendingRemovalInsteadOfFakingARollback` | Una cancellazione parziale nasconde la funzione e conserva il recupero senza simulare un rollback | Equivalente · `api_partial_delete_blocks_patch_and_invocation_until_delete_retry` osserva le DELETE effettive e il rifiuto pendente. `restart_after_partial_delete_reconciles_the_saved_registration` verifica che lo snapshot precedente rimanga durevole |
| `pendingRemoval_refusesInvocationLookupsAndChanges` | Il nome pendente rifiuta invocazione, modifica, scala e nuova registrazione | Portato al confine HTTP · `api_partial_delete_blocks_patch_and_invocation_until_delete_retry` verifica 409 `FUNCTION_REMOVAL_PENDING` con dettaglio della risorsa per tutti e quattro i percorsi, senza un nuovo provisioning o scale |
| `aRetriedDeleteThatSucceedsEndsThePendingRemoval` | Un secondo DELETE riuscito termina la rimozione e libera il nome | Equivalente per fine rimozione e 404 successivo · `api_partial_delete_blocks_patch_and_invocation_until_delete_retry`. `completing_one_pending_removal_preserves_other_recovery_records` conferma che il record completato sparisce anche dal catalogo durevole |
| `aRegistrationRollbackThatCannotUndoItselfKeepsTheLeftoversTraceable` | Un rollback di registrazione incompleto conserva un record di recupero per terminare la pulizia | Equivalente · `partial_provision_rollback_retains_recovery_and_resumes_cleanup` e `precommit_save_failure_with_partial_deprovision_retains_recovery` verificano risorsa residua, riserva del nome e retry |
| `anInvocationLookupRacingTheRemovalIsRefusedBeforeAndAfterTheFailure` | Durante e dopo una rimozione parziale, l'invocazione non raggiunge la replica | Equivalente per i due confini · `router_invokes_discovered_replica_over_http` verifica il rifiuto durante il teardown. `api_partial_delete_blocks_patch_and_invocation_until_delete_retry` prova la medesima proprietà dopo il guasto del provider |

## Build nativa e risorse del catalogo

- `FunctionCatalogRuntimeHintsTest.registersTheSnapshotJacksonIntrospectsFirst`,
  `FunctionCatalogRuntimeHintsTest.reachesTheRecordsNestedInsideTheSnapshot`
  e `FunctionCatalogRuntimeHintsTest.registersEveryComponentOfEveryPersistedRecordSoANewFieldCannotBreakTheImage`
  sono specifici di GraalVM. Verificano gli hint Jackson per radice,
  record annidati e ogni loro componente. Rust usa serializer compilati.
  `loads_and_rewrites_a_known_java_schema_one_snapshot_byte_for_byte`
  verifica la lettura e riscrittura del documento persistito, il confine
  di prodotto che in Java richiede gli hint.
- `FunctionCatalogCostMeasurementTest.measuresSnapshotMutationCostsAtDeclaredCatalogSizes`
  misura allocazioni JVM, byte serializzati, durata e un solo salvataggio
  per registrazione, modifica, cancellazione e scala a 1, 100 e 1.000 voci.
  `catalog_mutations_replace_one_snapshot_at_declared_sizes` verifica una
  sola pubblicazione del file per le stesse operazioni e dimensioni, oltre
  a dimensione e contenuto del documento persistito. Per lo scale conta
  separatamente una sola `PUT` al provider Kubernetes simulato. La misura
  delle allocazioni con `ThreadMXBean` appartiene alla JVM.

### Misura locale delle pubblicazioni

La fixture Rust apre un watch `IN_MOVED_TO` sulla directory del catalogo
dopo il caricamento ed esaurisce le mutazioni accettate prima di leggere la
coda degli eventi. Asserisce un solo evento per `functions.json`. In Linux il
cookie identifica i due eventi associati a uno stesso rename. [Manuale inotify](https://man7.org/linux/man-pages/man7/inotify.7.html)

| Voci iniziali | Snapshot Rust, minimo–massimo (byte) | Durata Rust, minimo–massimo (ms) | Pubblicazioni per operazione |
| ---: | ---: | ---: | ---: |
| 1 | 34–1.071 | 52,9–58,3 | 1 |
| 100 | 51.603–60.494 | 52,0–59,9 | 1 |
| 1.000 | 521.403–607.694 | 100,8–108,4 | 1 |

Le cifre sono campioni locali su ext4, in profilo Rust debug e con un
riscaldamento a dieci voci prima delle dodici misure. La durata esclude
semina e ripristino, e per lo scale comprende l’API Kubernetes simulata su
loopback. Java usa un provider mock e ha osservato un salvataggio in tutte
le dodici combinazioni. Le durate e i byte sono baseline informative.

```sh
cargo test --locked --offline --no-default-features --features k8s-deployment-provider \
  -p nanofaas-control-plane --lib catalog_mutations_replace_one_snapshot_at_declared_sizes \
  -- --nocapture
```

Nella copia Java di riferimento con JDK 25:

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test --rerun \
  --tests '*FunctionCatalogCostMeasurementTest.measuresSnapshotMutationCostsAtDeclaredCatalogSizes'
```

## Guasti di applicazione e recupero

| Caso Java · `FunctionApplicationPendingRecoveryTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `identicalPatchAfterListenerFailureReappliesWithoutAnotherCatalogWrite` | Ripetere un PATCH già persistito quando l'applicazione fallisce evita una nuova scrittura | Specifico Java per il guasto del listener Spring. Il caso equivalente con guasto effettivo del provider è portato nella prova seguente |
| `identicalPatchAfterProviderFailureReappliesWithoutAnotherCatalogWrite` | Il PATCH identico ripete l'applicazione pendente una sola volta | Portato · `managed_patch_commits_durable_spec_before_failed_remote_apply` predispone un guasto di salvataggio prima del retry. Il retry e il successivo no-op lasciano il guasto inutilizzato; solo un PATCH con un nuovo valore lo incontra |
| `identicalScaleAfterProviderFailureReappliesWithoutAnotherCatalogWrite` | Lo scale identico ripete il comando non applicato, poi diventa un no-op | Portato · `router_invokes_discovered_replica_over_http` verifica la ripetizione del PUT e il file durevole. Un guasto predisposto dopo il primo 500 del provider viene consumato soltanto dallo scale con valore diverso |
| `failedDeletePreservesPendingPatchForAnIdenticalNoWriteRetry` · `failedDeletePreservesPendingScaleForAnIdenticalNoWriteRetry` | Un DELETE fallito senza teardown applicato conserva la mutazione pendente | Deviazione approvata D23 per Kubernetes · `no_successful_kubernetes_delete_still_fences_pending_mutation_retries` inietta 403 per tutti e tre gli oggetti. Timeout e numero di repliche richiesti restano nel catalogo; PATCH e PUT identici ricevono 409 senza scritture e un nuovo DELETE completa la rimozione. Il retry delle due mutazioni senza cancellazione pendente è verificato in `pending_patch_and_scale_replay_only_the_latest_durable_intent`. Il percorso Docker one-shot è coperto separatamente da `delete_with_a_busy_one_shot_replica_keeps_the_catalog_record_unavailable`. |
| `reconcileFailureAfterDeleteSaveFailureStaysUnavailableUntilDeleteRetrySucceeds` · `unavailableDeleteRetryFailureRetainsRecoveryMarkersUntilDeleteSucceeds` | Dopo il guasto del salvataggio e della riconciliazione, un retry fallito conserva la copia di recupero senza rendere la funzione disponibile | Portato · `failed_rollback_reconcile_keeps_managed_record_hidden` inietta i tre guasti e verifica l'assenza dalla lista e l'invarianza del file. Solo il DELETE riuscito rimuove il record |
| `restartKeepsFailedReconcileUnavailableAndPublishesOnlyAfterAHealthyRestart` | Il riavvio mantiene il record non disponibile finché la riconciliazione torna a riuscire | Portato per la sequenza di riavvio in `listeners_open_only_after_managed_reconciliation_finishes`. Il primo processo conserva il record e risponde `FUNCTION_APPLICATION_PENDING`. Il secondo serve il record dopo il recupero. Il guasto iniziale di rollback è verificato separatamente da `failed_rollback_reconcile_keeps_managed_record_hidden` |
| `rollbackCannotPublishAnUnavailableRecordToAReaderThatAlreadyStartedLookup` | Un lettore che si sovrappone alla riconciliazione fallita non ottiene un target | Portato per l'invariante Rust · `failed_rollback_reconcile_keeps_managed_record_hidden` sospende la riconciliazione e controlla lista, lookup e dispatch prima e dopo il guasto. Il test Java inserisce un checkpoint interno fra controllo di disponibilità e lettura; in Rust la decisione di lookup avviene sotto lo stesso lock del registro |
| `managedCatalogEntryStaysNonPublicWhilePrecreatedReadersWaitForRestore` | Il record gestito non è pubblico durante il ripristino | Portato per il confine pubblico Rust · `listeners_open_only_after_managed_reconciliation_finishes` blocca la riconciliazione del processo avviato e prova che entrambe le porte sono chiuse. Java consente accessi a un registro precreato e mostra soltanto i record non gestiti |
| `partialDeprovisionThatRacesManualScaleReturnsConflictWithoutProviderScale` | Un PUT accodato a una rimozione parziale riceve un conflitto e non raggiunge il provider | Portato · `api_partial_delete_blocks_patch_and_invocation_until_delete_retry` trattiene la DELETE del Service, accoda lo scale e verifica due risposte 409 e nessun accesso a `/scale` |
| `pendingMarkersKeepTheLatestPerFunctionAndGoOnceAppliedOrRemoved` · `aRestartStartsWithoutTheVolatileApplicationMarkers` | Resta l'ultima mutazione pendente. Applicazione, rimozione e riavvio non riutilizzano marcatori obsoleti | Portato · `pending_patch_and_scale_replay_only_the_latest_durable_intent` verifica che si riapplichino soltanto gli ultimi timeout e target persistiti, senza salvare di nuovo il catalogo. `catalog_reload_and_reregistration_discard_pending_application_markers` verifica la rimozione dei marcatori al riavvio e alla nuova registrazione |

## Servizio delle funzioni

| Caso Java · `FunctionServiceTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `register_returnsRegisteredFunctionContract` | Il risultato espone il record registrato con i metadati effettivi | Specifico Java per la firma `Optional<RegisteredFunction>` verificata per riflessione. Il contratto Rust `Result<FunctionResponse, MutationError>` e la proiezione effettiva sono esercitati da `managed_metadata_is_consistent_across_register_get_and_list` |
| `register_deploymentMode_provisionsAndSetsUrl` | Valida prima del provisioning e conserva l'identità della funzione gestita | Equivalente per provisioning e backend · `registration_rejects_image_validation_conflict_and_keeps_catalog_unchanged` e `same_name_delete_waits_for_provisioning_before_removing_the_committed_function`. Kubernetes Rust espone i riferimenti di Deployment e Service e risolve l'endpoint dal pool |
| `register_duplicate_returnsEmptyAndDoesNotDeprovision` · `register_duplicateSkipsImageValidationOnConflict` | Una registrazione duplicata rifiuta prima di validazione, provisioning e cleanup | Portato · `duplicate_managed_registration_skips_validation_and_provider_mutations` usa una seconda immagine e verifica che il provider mantenga la stessa configurazione senza chiamate di scrittura |
| `register_localMode_noProvisioning` | Una funzione LOCAL non viene affidata al provider | Equivalente · `experimental_refusals_precede_registration` registra LOCAL in un processo senza provider; `startup_reconciles_managed_entries_in_name_order_and_restores_external_capacity` verifica separatamente l'assenza di chiamate gestite per un record non gestito |
| `register_listenerFailure_rollsBackRegistryAndProvisionedResources` · `register_multiListenerFailure_compensatesPreviouslyNotifiedListeners` | Un errore di pubblicazione non lascia visibile la funzione e libera le risorse create | Equivalente per l'esito durevole in `catalog_size_refusal_compensates_provisioned_resources`. La compensazione di listener Spring già notificati riguarda una fase specifica Java |
| `remove_existing_deprovisions` · `remove_nonexistent_returnsEmpty` | DELETE noto deprovisiona una sola volta; DELETE ignoto riporta assenza | Equivalente · `same_name_delete_waits_for_provisioning_before_removing_the_committed_function` e `register_defaults_omissions_and_delete` |
| `remove_listenerFailure_keepsRegistryAndResourcesConsistent` · `remove_multiListenerFailure_compensatesPreviouslyNotifiedListeners` | Un guasto durante la rimozione non espone uno stato incoerente | Specifico Java per la compensazione dei listener. Rust protegge la transazione di catalogo e la capacità con `failed_delete_save_reconciles_with_fresh_generation_and_fences_old_permit`, mentre D23 conserva il recupero dopo una rimozione solo parziale |
| `setReplicas_success` · `setReplicas_nonDeployment_throws` · `setReplicas_notFound_returnsEmpty` · `setReplicas_returnsEmptyWhenCoordinatorFindsFunctionAlreadyRemoved` | Verifica scala riuscita, rifiuto su modalità errata e assenza prima o dopo una cancellazione concorrente | Equivalente · `replica_route_accepts_zero_and_persists_the_requested_count`, `replica_routes_reject_missing_and_external_functions_without_provider_io` e `router_invokes_discovered_replica_over_http` sintetizzano i quattro percorsi, con verifica dell'assenza di scale verso la risorsa rimossa |
| `list_returnsAllFunctions` · `get_existing_returnsSpec` | Il servizio restituisce tutti i record visibili e la specifica del nome richiesto | Equivalente · `register_defaults_omissions_and_delete` confronta GET e lista con la registrazione. `listeners_open_only_after_managed_reconciliation_finishes` verifica tre record con modalità diverse |
| `update_appliesConcurrencyWithoutRedeployingTheFunction` · `update_notifiesListenersWithTheNewSpec` | PATCH applica la concorrenza aggiornata senza riprovisionare e aggiorna la capacità | Equivalente per l'aggiornamento in-place · `mixed_managed_external_mutations_serialize_across_gated_provider_io` verifica l'aggiornamento applicato al Deployment esistente. `capacity_patch_counts_existing_physical_work_in_the_same_incarnation` prova il limite effettivo dopo PATCH senza reset della generazione. Java verifica la notifica tramite mock |
| `update_leavesOmittedFieldsAlone` · `update_replacesTheConcurrencyControlBlock` · `update_unknownFunction_returnsEmpty` | I campi omessi si conservano, il blocco di controllo presente viene sostituito e il nome assente restituisce 404 | Equivalente · `patch_null_preserves_values_and_control_replaces_whole_block` e `patch_rejects_immutable_and_invalid_fields_without_partial_mutation` |
| `update_rejectsInvalidBounds` | La specifica risultante non conserva un minimo superiore al massimo del controller | Da allineare come parte della [normalizzazione della scalabilità](resolver-scaling-difference.md). Il test Java asserisce la normalizzazione riuscita, non un 400, quindi il test Rust sui limiti delle repliche copre un altro contratto |
| `registrationCommitsDurablyOnlyAfterProvisionAndListeners` | La funzione non è pubblicata prima del provisioning | Equivalente per la sequenza Rust · `same_name_delete_waits_for_provisioning_before_removing_the_committed_function` prova l'assenza del record pubblico e durevole durante l'I/O, poi la pubblicazione. Rust installa la capacità dopo il salvataggio; il mock Java invoca il listener prima di `put` |
| `register_catalogFailure_rollsBackListenersAndDeprovisions` · `update_catalogFailure_leavesOldValueAndListenersUntouched` · `remove_catalogFailure_restoresReplaysAndReconciles` | Verifica gli effetti osservabili dei guasti prima del commit nelle tre operazioni | Equivalente · rispettivamente `catalog_size_refusal_compensates_provisioned_resources`, `managed_patch_precommit_failure_does_not_touch_provider` e `failed_delete_save_reconciles_with_fresh_generation_and_fences_old_permit` |
| `interruptedRegistration_leavesNoCatalogEntryForOrphanBackendResource` | Una registrazione il cui salvataggio fallisce dopo il provisioning non lascia un record pubblico al riavvio | Equivalente per il caso effettivo · il test Java inietta un guasto di salvataggio e ricarica il catalogo. `catalog_size_refusal_compensates_provisioned_resources` verifica che il provider abbia creato risorse, che la compensazione avvenga e che il file non sia pubblicato. `missing_catalog_loads_empty` prova il successivo caricamento senza record |
