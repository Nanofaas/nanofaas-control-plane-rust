# Capacità della libreria execution-runtime

Questa scheda riguarda i 60 metodi inventariati nel package Java
`platform/libs/execution-runtime/.../controlplane/capacity`.
Tutti i 60 metodi sono classificati. Le righe indicano le differenze
di granularità del locking e della contabilità, dove rilevanti.

## Lifecycle della generazione

| Caso Java · `GenerationLifecycleTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aFreshGenerationIsActiveAndHoldsNothing` | Nuova generazione attiva e senza prenotazioni | Equivalente · `fresh_generation_is_active_and_empty` |
| `retiringAnEmptyGenerationClosesItAtOnce` | Il ritiro di una generazione vuota la rimuove subito | Equivalente · `retiring_an_empty_generation_closes_at_once` verifica anche che la vecchia identità non ammetta lavoro |
| `retiredStateSurvivesUntilItsLastResourceComesBack` | Conservare l'identità in ritiro finché una risorsa è ancora detenuta | Equivalente · `retiring_generation_drains_on_last_lease_release_exactly_once` trattiene due lease e verifica lo stato dopo ciascun rilascio |
| `onlyAnActiveGenerationAdmitsNewWork` | Una generazione in ritiro o chiusa non può essere riaperta con una nuova prenotazione | Equivalente · `only_the_active_generation_admits_and_old_release_does_not_touch_replacement` e `retiring_an_empty_generation_closes_at_once` |
| `theClosingTransitionIsReportedExactlyOnce` | Rilasci e ritiri ripetuti non duplicano la chiusura | Equivalente per il lifecycle · `retiring_generation_drains_on_last_lease_release_exactly_once` verifica la rimozione e l'idempotenza del rilascio. Il registro Rust non restituisce al chiamante un booleano di chiusura |
| `aReleaseOfNothingNeverGoesNegative` | Il rilascio ripetuto non può portare il conteggio sotto zero | Equivalente · `lease_release_is_idempotent_and_drop_releases_exactly_once`. L'interfaccia Rust richiede una lease per rilasciare la capacità |
| `retainIfBelowEnforcesTheOwnersCeilingTogetherWithTheIncrement` | Controllo del tetto e prenotazione sono atomici | Equivalente · `concurrent_acquisition_never_exceeds_the_ceiling` lancia 16 candidati per 4 posti e verifica che ne siano concessi esattamente 4 |
| `underContentionExactlyOneReleaseSeesTheGenerationClose` | I rilasci concorrenti di una generazione in ritiro devono drenare tutto e chiuderla una volta | Portato per gli effetti osservabili · `concurrent_retired_releases_drain_without_reopening_the_replacement` rilascia 16 lease in concorrenza, verifica un callback per lease e la rimozione dell'entrata ritirata. La generazione sostitutiva resta occupata fino al proprio rilascio. Il booleano Java che identifica l'ultimo rilascio non ha un equivalente nell'interfaccia Rust |

## Configurazione

| Caso Java · `InvocationCapacityPropertiesTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `calibratedDefaultsAreFiniteAndInternallyConsistent` | Mantenere i budget validati per ingress, esecuzioni, input e waiter | Equivalente · `defaults_match_the_canonical_properties` carica i default tramite il parser, verificando i sette limiti |
| `invalidAndInconsistentValuesFailValidation` | Rifiutare quota per funzione incoerente, ingress oltre `i32::MAX` e waiter globali zero | Equivalente · `capacity_limits_stay_strict_and_pairs_are_validated` esercita i tre rifiuti nelle opzioni di startup |

## Registro della capacità di dispatch

| Caso Java · `FunctionCapacityRegistryTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `twoRegistriesNeverMintEqualGenerations` | Registri distinti assegnano identità diverse | Equivalente · `generation_ids_are_positive_and_unique_across_independent_registries` |
| `idleOperationPausesBothAcquisitionPathsWithoutHoldingCapacityLocks` | Durante un'operazione idle si chiudono i due percorsi della funzione, senza bloccare altri progressi | Equivalente e rafforzato · `idle_pause_blocks_generation_and_direct_acquisition_until_resumed` osserva il blocco, l'acquisizione di un'altra funzione e la riapertura |
| `acquiredDispatchPreventsIdleOperation` | Una lease attiva impedisce l'avvio dell'operazione idle | Portato nella stessa prova · il callback è rifiutato con la lease detenuta e accettato dopo il rilascio |
| `failedIdleOperationsRestoreDispatchAndPreserveGovernorPause` | Fallimento o eccezione rimuovono la pausa temporanea ma conservano il limite effettivo | Equivalente · `failed_idle_operations_resume_dispatch` |
| `retiringAPausedGenerationCannotResumeOrNotifyItsReplacement` | L'operazione di una generazione ritirata non riapre e non notifica la sostituta | Equivalente · `idle_operation_resumes_its_captured_generation_without_touching_replacement` |
| `capacityIsBoundedAndALeaseGivesItsSlotBackOnce` | Concorrenza limitata e rilascio idempotente | Equivalente · `concurrent_acquisition_never_exceeds_the_ceiling` e `lease_release_is_idempotent_and_drop_releases_exactly_once` |
| `capacityListenerFiresOnlyWhenARaiseOpensADispatchableSlot` | Notificare solo quando un aumento rende possibile il dispatch | Equivalente · `effective_raise_opens_once_and_no_op_raise_does_not_spam` |
| `reRegisteringWithAHigherConcurrencyNotifiesOnlyWhenItOpensASlot` | Conservare la regola di notifica anche quando l'aumento viene dalla registrazione | Equivalente · `re_registration_raise_opens_once` |
| `releasingANameBasedLeaseNotifiesOnlyWhenItReopensAFullGeneration` | Il rilascio per nome notifica una sola volta alla riapertura | Equivalente · `direct_lease_release_opens_once_and_retired_release_does_not_signal` |
| `aRetiredGenerationsNameBasedReleaseDoesNotNotify` | Un rilascio vecchio non notifica per la generazione corrente | Equivalente · `direct_lease_release_opens_once_and_retired_release_does_not_signal` |
| `configuredConcurrencyAndRemovalAreSafe` | Il limite effettivo rispetta quello configurato e la rimozione rifiuta ulteriori acquisizioni | Equivalente · `effective_concurrency_clamps_and_lowering_never_evicts_held_leases` e `retiring_an_empty_generation_closes_at_once` |
| `lateReleaseCannotAffectReRegisteredGeneration` | Un rilascio tardivo conserva l'occupazione della sostituta | Equivalente · `only_the_active_generation_admits_and_old_release_does_not_touch_replacement` |
| `removedReturnedStateCannotAcquireAndLateDirectReleaseDoesNotTouchNewGeneration` | L'identità rimossa non ammette più lavoro e la lease diretta vecchia non rilascia quella nuova | Equivalente · `only_the_active_generation_admits_and_old_release_does_not_touch_replacement` e `direct_lease_release_opens_once_and_retired_release_does_not_signal`. Lo snapshot Rust non è un handle di mutazione |
| `uniqueRemovedFunctionsDoNotRetainLifecycleEntries` | L'uso di nomi distinti non accumula entrate dopo la rimozione | Equivalente · `removed_functions_do_not_retain_lifecycle_entries` |
| `differentFunctionsDoNotShareLifecycleLock` | Una funzione può progredire mentre l'operazione di un'altra è sospesa | Coperto per le operazioni esterne da `idle_pause_blocks_generation_and_direct_acquisition_until_resumed`. Rust serializza le mutazioni brevi della mappa sotto un mutex comune e chiama le operazioni esterne dopo averlo liberato. Il caso Java con il lock interno occupato ha una granularità diversa |
| `removalWithoutActiveSlotsAllowsImmediateReRegistration` | Dopo la rimozione a vuoto lo stesso nome accetta subito una registrazione con parametri nuovi | Equivalente per composizione · `retiring_an_empty_generation_closes_at_once` verifica l'assenza dell'entrata e `patch_preserves_identity_and_delete_recreate_changes_it` verifica la nuova registrazione. Il percorso occupato è esercitato separatamente |
| `directDeactivationOfIdleReturnedStateRemovesRegistryEntry` | Disattivare un nome senza lavoro rimuove l'entrata | Equivalente attraverso `retiring_an_empty_generation_closes_at_once`. Rust esegue l'operazione tramite il registro |
| `concurrentAcquisitionNeverExceedsConfiguredBound` | I candidati simultanei non superano il tetto configurato | Equivalente · `concurrent_acquisition_never_exceeds_the_ceiling`, configurato ed effettivo a 4 |
| `concurrentAcquisitionNeverExceedsLoweredEffectiveBound` | I candidati simultanei rispettano l'effettivo ridotto anche con un tetto configurato maggiore | Portato nel caso configurato 8 ed effettivo 2 di `concurrent_acquisition_never_exceeds_the_ceiling` |
| `removeAndReRegisterMintANewIdentityAndFenceTheOldLease` | Il registro crea una nuova identità e isola la vecchia | Equivalente · `only_the_active_generation_admits_and_old_release_does_not_touch_replacement` |
| `aGenerationClosesOnlyOnceItsLastSlotComesBack` | Il ritiro conserva la generazione finché drena l'ultima lease | Equivalente · `retiring_generation_drains_on_last_lease_release_exactly_once` |
| `reRegistersWhileRemovedFunctionStillDrains` | Si può registrare la sostituta mentre la funzione precedente drena | Equivalente · `multiple_retired_generations_drain_independently_and_clean_up` |
| `observesRemovedGenerationUntilItsLeaseDrains` | Il contatore delle generazioni ritirate scende solo al termine del drenaggio | Equivalente · `retiring_generation_drains_on_last_lease_release_exactly_once` |
| `observesOldGenerationWhileReplacementIsActive` | La nuova registrazione non maschera il drenaggio della precedente | Equivalente · `concurrent_retired_releases_drain_without_reopening_the_replacement` |
| `readingTheActiveGenerationDoesNotWaitForTheFunctionsLock` | Il lettore dello scheduler può osservare l'identità mentre un'altra operazione è sospesa | Portato per la sospensione dell'operazione idle · `idle_pause_blocks_generation_and_direct_acquisition_until_resumed` verifica sia `active_generation` sia lo snapshot prima di sbloccare il callback. Le letture Rust condividono il breve lock della mappa |
| `theActiveGenerationReadFollowsRegistrationRemovalAndReRegistration` | Le letture seguono la pubblicazione, la rimozione e la sostituzione delle identità | Equivalente · `retiring_an_empty_generation_closes_at_once` e `only_the_active_generation_admits_and_old_release_does_not_touch_replacement` |

## Ammissione, quote e budget dinamici

| Caso Java · `InvocationCapacityTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `inputReservationErrorRollsBackTheExecutionReservation` | Un rifiuto dell'input non lascia occupato alcun posto di esecuzione | Equivalente · `input_quota_is_exact_globally_and_per_function` osserva i contatori prima e dopo il rifiuto. Rust verifica entrambe le quote prima di caricare la prenotazione |
| `globalExecutionLimitAggregatesAcrossFunctionNames` | Il limite globale aggrega nomi distinti | Equivalente · `execution_quota_is_exact_under_two_functions_and_rolls_back` |
| `perFunctionLimitIncludesOldAndNewGenerations` | Le generazioni vecchia e nuova condividono il limite per nome | Portato · `old_generation_guards_still_charge_named_budgets_and_spare_replacement` verifica rifiuti distinti per esecuzioni, input e waiter |
| `inputSaturationRollsBackTheDistinctExecutionReservation` | Al rifiuto per input resta intatta l'esecuzione già ammessa | Equivalente · `input_quota_is_exact_globally_and_per_function` e `concurrent_admissions_enforce_execution_and_input_budgets_atomically` |
| `canonicalInputDrainsOnlyAfterBaseAndEveryPhysicalReaderClose` | L'input resta imputato fino alla chiusura dell'ultimo lettore fisico | Equivalente · `retained_input_reference_state_matches_the_pinned_lease` verifica i riferimenti e `callback_completes_held_caller_and_keeps_capacity_until_drain` verifica il budget mentre il trasporto è ancora aperto |
| `retryReadersShareOneCanonicalReservationWithoutDoubleCharging` | Un retry usa la stessa prenotazione di input | Equivalente nella coda async · `cap_four_retry_dispatch_overlaps_the_old_physical_reader` verifica che due lettori fisici sovrapposti condividano i byte canonici |
| `inputReferenceCountHasAnExplicitBoundAndNeverChangesQuotaOnRefusal` | Un lettore oltre il limite non altera il budget | Equivalente · `retained_input_reference_state_matches_the_pinned_lease` e `retry_cannot_open_another_reader_while_the_prior_transport_still_holds_input` |
| `concurrentAdmissionNeverExceedsTheGlobalCap` | La concorrenza non supera il limite globale | Portato · `concurrent_admissions_enforce_execution_and_input_budgets_atomically` sincronizza 16 concorrenti e mantiene tutte le prenotazioni riuscite durante l'osservazione |

| Caso Java · `ResourceQuotaTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aSuccessfulReservationAttributesUnitsToItsOwnerAndGeneration` | Ogni prenotazione è attribuita al suo proprietario | Equivalente per la proprietà osservabile · `old_generation_guards_still_charge_named_budgets_and_spare_replacement` distingue guardie e importi. I contatori di budget Rust aggregano per nome, mentre la capacità fisica separa le generazioni |
| `globalSaturationRejectsAReservationWithoutChangingAnyCounter` | Il rifiuto globale lascia intatti i contatori | Equivalente · `execution_quota_is_exact_under_two_functions_and_rolls_back` e `input_quota_is_exact_globally_and_per_function` |
| `perFunctionSaturationIncludesEveryGenerationOfTheSameName` | Anche il lavoro della generazione ritirata concorre alla quota del nome | Portato · `old_generation_guards_still_charge_named_budgets_and_spare_replacement` |
| `closeIsIdempotentAndCountersCannotGoNegative` | Ogni prenotazione restituisce il suo importo una sola volta | Equivalente per i budget e l'ownership Rust · le guardie sono possedute e rilasciate da `Drop`; `callback_before_dispatch_releases_each_reservation_once` e `retained_input_reference_state_matches_the_pinned_lease` verificano anche la chiusura ripetuta del lavoro logico e del proprietario base |
| `aLateOldGenerationCloseCannotReleaseTheNewGenerationsReservation` | Restituire solo l'importo del vecchio proprietario | Portato · `old_generation_guards_still_charge_named_budgets_and_spare_replacement` mantiene l'addebito della sostituta dopo il rilascio del vecchio |
| `aRetiredGenerationCannotRecreateAccountingAfterItDrains` | L'identità ritirata non può ottenere di nuovo capacità | Equivalente per il dispatch legato a una generazione · `only_the_active_generation_admits_and_old_release_does_not_touch_replacement`. `direct_admission_uses_current_name_capacity_but_retries_stay_fenced` verifica la distinzione Rust fra prima ammissione per nome e retry con identità |
| `anUncommittedBatchRollsBackEverySuccessfulIntermediateReservation` | Il rifiuto parziale non lascia addebiti intermedi | Equivalente per il percorso Rust · `concurrent_admissions_enforce_execution_and_input_budgets_atomically` e `input_quota_is_exact_globally_and_per_function` verificano l'effetto. I due budget sono verificati e caricati nella medesima sezione critica |
| `committingABatchLeavesItsReservationWithThePublishedOwner` | Il lavoro pubblicato mantiene le risorse fino al completamento | Equivalente · `soak_metrics_track_live_owners_and_release_after_completion` e `callback_completes_held_caller_and_keeps_capacity_until_drain` verificano il mantenimento dei proprietari logico e fisico |
| `concurrentReservationsNeverExceedGlobalOrPerFunctionCaps` | Quote globali e per nome reggono alle prenotazioni simultanee | Portato · `concurrent_admissions_enforce_execution_and_input_budgets_atomically` |

| Caso Java · `ResourceQuotaRuntimeLimitsTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `reducingBelowOccupancyDoesNotEvictAndAdmissionResumesAfterDrain` | Abbassare una quota sotto l'occupazione conserva le prenotazioni e blocca nuove ammissioni fino al drenaggio | Equivalente · `replacing_admission_limits_preserves_existing_reservations` |
| `increasingLimitsPreservesGenerationOwnership` | L'aumento di quota non trasferisce l'addebito delle risorse già occupate | Portato · `increasing_limits_preserves_ownership_across_replacement` ricrea la funzione mentre la vecchia generazione trattiene 3 byte, aumenta la quota attraverso `replace_admission_limits`, ammette la sostituta con 5 byte e verifica che al rilascio del primo guard restino una prenotazione e 5 byte. Rust aggrega il conteggio per nome e rilascia gli addebiti tramite guard distinti |

## Waiter

| Caso Java · `WaiterCapacityTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `reservationsEnforceGlobalAndPerFunctionCapsAndDrainExactlyOnce` | I tetti dei waiter valgono per nome e globalmente e i posti tornano disponibili | Equivalente · `waiter_quota_is_exact_globally_and_per_function` |
| `lateOldGenerationCloseCannotReleaseAReplacementWaiter` | Il rilascio della vecchia guardia conserva la guardia della sostituta | Portato · `old_generation_guards_still_charge_named_budgets_and_spare_replacement` |
| `closeFencesAdmissionAndDrainsPublishedWaiters` | Il server in chiusura rifiuta nuovi waiter e libera gli esistenti | Equivalente al confine del server · `shutdown_cancels_active_execution_and_closes_listeners` e `shutdown_racing_waiter_reservations_fences_new_callers_and_drains_guards`. Rust conserva l'addebito fino alla fine della connessione o della guardia |
| `aWaiterForOneFunctionDoesNotQueueBehindAnotherFunctionsReservation` | Un'attesa sul lock di una funzione non deve bloccare la prenotazione di un'altra | Specifico dell'implementazione Java · la prenotazione Rust tocca il mutex globale per una sezione breve e non invoca codice di funzione dentro il lock. `waiter_quota_is_exact_globally_and_per_function` verifica l'ammissione distinta per nome, non un'assenza di contesa |
| `closeRacingReservationsLeavesNoWaiterAndNoReservation` | Chiusura e nuovi arrivi contemporanei non lasciano prenotazioni | Portato · `shutdown_racing_waiter_reservations_fences_new_callers_and_drains_guards` verifica il rifiuto dopo il fence e il drenaggio di tutte le guardie accettate |

## Baseline Java locale

Le sette suite passano 60 test, senza casi ignorati. Dalla radice della
copia Java, con Gradle e JDK 25 già disponibili:

```sh
./gradlew --offline -PjavaVersion=25 :execution-runtime:test \
  --tests 'it.unimib.datai.nanofaas.controlplane.capacity.*'
```

## Verifica Rust locale

DeepSeek ha proposto di concorrere sul rilascio delle lease già detenute
e mantenere occupata una generazione sostitutiva. Il test usa il
listener di disponibilità come controllo sulla generazione attiva.
Il rilascio di una generazione ritirata ne rimuove l'entrata senza
emettere quello stesso segnale.

```sh
cargo test --locked --offline -p nanofaas-control-plane --lib capacity_generation::
```

Per il confronto delle quote e dei lock, DeepSeek `xhigh` ha proposto
barriere per l'ammissione contemporanea e un limite di attesa alla prova
che osserva un'operazione sospesa. I guard ammessi restano trattenuti
mentre il test confronta occupazione globale e occupazione per nome.
Nella prova di shutdown possono passare zero o più contendenti prima
del fence, ma dopo il fence ogni nuovo arrivo è rifiutato e tutti i
contatori devono tornare a zero quando i guard sono rilasciati.

```sh
cargo test --locked --offline --workspace
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features async-queue --test m3_async_queue \
  cap_four_retry_dispatch_overlaps_the_old_physical_reader
```
