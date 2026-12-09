# Lifecycle del dispatch e ammissione dei chiamanti

Questa scheda confronta 30 metodi Java di cinque classi, tutti passati
nella baseline locale. La [scheda replay](control-plane-replay-waiters.md)
copre i risultati restituiti al chiamante. Qui le asserzioni principali
riguardano la proprietà della capacità e l'ordine di rilascio, il confine
fra claim e pubblicazione e il limite delle attese concorrenti.

| Caso Java · `DispatchLifecycleAndCancellationTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `directAdmissionAtConcurrencyOneAdmitsExactlyOneOfOneHundred` | La concorrenza diretta a uno lascia passare una sola invocazione | Equivalente per composizione · `direct_concurrency_saturation_is_an_empty_429_without_leaks` verifica il rifiuto HTTP. `concurrent_acquisition_never_exceeds_the_ceiling` verifica la gara al confine della capacità |
| `directDispatchAcquiresAndReleasesItsLeaseExactlyOnce` | Un dispatch diretto acquisisce e restituisce una sola lease | Equivalente · `direct_lease_release_opens_once_and_retired_release_does_not_signal` osserva il rilascio singolo, più la prova HTTP del limite diretto |
| `nonInterruptibleLocalHandlerKeepsItsSlotUntilTheWorkEnds` | Un lavoro non interrompibile conserva la capacità fisica | Specifico dell'handler JVM per LOCAL. Rust LOCAL restituisce l'input. Il vincolo di trasporto è verificato da `callback_notifies_waiter_without_releasing_held_transport_capacity` |
| `administrativeExpiryCancelsTheRawTransportAndReleasesTheLease` | La scadenza chiude il trasporto effettivo e rilascia la capacità | Portato · `administrative_expiry_closes_the_held_transport_and_archives_the_error` osserva EOF prima dello shutdown, seguito da drenaggio di input e capacità |
| `cancellingTheRawHttpFutureDisposesTheTransportSubscription` | Cancellare il future del trasporto chiude la connessione | Equivalente al confine HTTP · la nuova prova controlla EOF reale e `shutdown_closes_idle_and_held_transports_while_state_clone_lives` esercita la cancellazione da shutdown. La sottoscrizione Reactor è specifica di Java |
| `administrativeExpiryCancelsTheHttpTransportAndArchivesTheOutcome` | Richiesta inviata e abortita, con risultato amministrativo conservato | Portato · la nuova prova verifica un unico POST, errore `EXECUTION_EXPIRED` per il waiter e GET dell'archivio con stesso ID e stesso errore |
| `doubleCallbackReleasesCapacityOnce` | Due callback non duplicano il rilascio | Equivalente per ownership · `callback_completes_held_caller_and_keeps_capacity_until_drain` distingue duplicati logici dal rilascio fisico |
| `leaseReleaseIsIdempotentAndFencedByGeneration` | Una lease si restituisce una volta alla generazione corretta | Equivalente · `lease_release_is_idempotent_and_drop_releases_exactly_once` e `a_lease_releases_only_its_own_registry_and_generation` |
| `retiredLeaseDoesNotDecrementTheNewRegistration` | Una lease ritirata non altera la sostituzione a pari nome | Equivalente · `only_the_active_generation_admits_and_old_release_does_not_touch_replacement` |

| Caso Java · `ExecutionLifecycleTerminalTransitionTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `weightEvictionDuringCompletionLeavesATombstoneAndNeverReDispatches` | L'esito perso per peso lascia 410 e un solo lavoro | Equivalente · `byte_evicted_result_keeps_key_tombstone_and_replay_returns_gone` |
| `ttlEvictionDuringCompletionRespectsTheRetentionBoundary` | Il binding terminale scade rispetto al completamento | Equivalente per composizione · `published_lifetime_is_max_lifetime_and_terminal_is_ttl_from_completion` e `background_expiry_returns_the_slot_without_requests_or_scrapes` |
| `delayedKeyPublishAfterCompletionStillProtectsTheKey` | Un completamento precoce non lascia la chiave libera | Specifico dell'ordine Java. Rust pubblica record e claim nella stessa sezione critica prima di abilitare l'I/O. `publishing_a_claim_wakes_callers_already_waiting_for_admission` copre l'osservazione della pubblicazione |
| `concurrentReplaysDuringTheTerminalTransitionNeverStartANewExecution` | Replay concorrenti attraverso la conclusione conservano lo stesso ID | Equivalente al confine pubblico · `concurrent_keyed_waiters_share_one_execution_and_replay_original_payload` verifica ammissioni live, rifiuti alla saturazione, risposte terminali e replay concorrenti, con un solo POST |
| `aThrowingTerminalListenerDoesNotInterruptTheTransitionOrCleanup` | Il fallimento di un osservatore non perde esito, chiave o pulizia | Specifico del listener Java. Lo store Rust pubblica esito e binding sotto lo stesso lock; il percorso invocazione non inserisce listener configurabili tra i due |
| `doubleCompletionIsIdempotent` | Una conclusione tardiva non sovrascrive l'archivio | Equivalente · `http_first_completion_is_not_replaced_by_callback` e `a_late_terminal_publication_cannot_replace_the_first_outcome` |
| `completionAgainstAdministrativeExpirySettlesExactlyOnce` | Expiry e completamento non duplicano esito o rilascio | Portato · `completion_and_administrative_expiry_settle_the_keyed_execution_once` prova entrambi gli ordini e il lancio concorrente con barriera. Il waiter riceve lo stesso esito conservato nell’archivio, con un solo aggiornamento dei contatori. Dopo la scadenza vincente la chiave è liberata. La capacità fisica e l’input si liberano al rilascio dei guard. |

| Caso Java · `InvocationExecutionFactoryTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `createOrReuseExecution_stopsWaitingOnAClaimThatIsNeverPublished` | Il claim pendente ha attesa limitata | Equivalente · `pending_claim_uses_function_deadline_before_reserving_a_result_waiter` verifica il limite esplicito senza consumare un waiter risultato |
| `createOrReuseExecution_sameKeyWaitsForPendingClaimThenReturnsPublishedExecution` | Il caller trova il record pubblicato sulla chiave che attendeva | Equivalente · `publishing_a_claim_wakes_callers_already_waiting_for_admission` |
| `createOrReuseExecution_doesNotUseThreadOnSpinWait` | Evitare busy-wait durante il claim | Specifico della verifica lessicale Java per `Thread.onSpinWait`; Rust attende una notifica asincrona con deadline, esercitata dalle due prove precedenti |
| `createOrReuseExecution_whenInterruptedWhileWaitingForPendingClaim_abortsAndPreservesInterrupt` | La cancellazione interrompe l'attesa senza alterare la chiave altrui | Portato per la cancellazione del future · `cancelling_unpublished_and_waiting_callers_releases_only_their_ownership` guida il router Axum in-process, osserva la richiesta sospesa sul claim pendente e la scarta. Le riserve del titolare restano intatte, un altro chiamante può ancora attendere e il flag di interrupt resta specifico di Java. |

| Caso Java · `P07dWaiterAdmissionTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `productionConstructorsCannotBypassFiniteWaiterCapacity` | I percorsi normali rispettano il limite waiter | Specifico del test Java sui costruttori. Rust prova il limite via HTTP con `waiter_quota_is_exact_globally_and_per_function` |
| `massivePendingReplaySaturatesWaitersWithoutRedispatchOrRetainedRejections` | Rifiuti ripetuti non cambiano riserve o inviano un altro POST | Portato · `concurrent_keyed_waiters_share_one_execution_and_replay_original_payload` occupa otto slot, verifica cento rifiuti HTTP waiter con snapshot invariato e conclude i waiter sullo stesso esito |
| `newExecutionIsPublishedBeforeWaiterAdmissionAndRolledBackWhenTheWaiterIsRefused` | Un rifiuto waiter non lascia record, input o claim residui | Equivalente per esito · `waiter_quota_failure_abandons_the_claim` prova riuso della chiave e assenza di dispatch. L'ordine interno di pubblicazione Java non è un vincolo Rust |
| `divergentDeadlinesDetachOnlyTheShortWaiter` | Il timeout breve libera solo il waiter breve | Equivalente · `timed_out_keyed_waiter_does_not_cancel_execution_or_its_replay` e la [prova offload](control-plane-replay-waiters.md) |
| `archivedReplayStillRequiresTransientWaiterAdmission` | Anche il replay terminale rispetta la quota waiter | Equivalente · `retained_replay_still_respects_global_waiter_capacity` e `gone_replay_still_respects_global_waiter_capacity` |
| `globalAndPerFunctionCapsApplyBeforeDirectAsyncAndSyncAttachments` | Tutte le strategie di attacco del waiter rispettano entrambe le quote | Portato · `waiter_quota_is_exact_globally_and_per_function` e le varianti `waiter_quota_is_exact_through_the_function_queue` e `waiter_quota_is_exact_through_the_sync_queue` percorrono HTTP con cap globale 2 e cap per funzione 1. Il secondo waiter per la stessa funzione riceve 429, un’altra funzione occupa il secondo posto e una terza riceve 429 globale. Entrambi i rifiuti lasciano invariato lo snapshot. Due chiamate arrivano al backend e tutte le riserve si liberano. |
| `enqueuePublicationFailureRollsBackWaiterExecutionAndInput` | Il fallimento di pubblicazione drena tutte le prenotazioni | Portato al confine del rifiuto · `full_function_queue_rolls_back_a_keyed_sync_publication` riempie la coda per funzione e invia una nuova invocazione sincrona con chiave. Il ritorno 429 conserva lo snapshot di esecuzioni, input, waiter e chiavi, senza un nuovo POST. Il ticket già accettato conclude normalmente e la chiave rifiutata si riusa. Il riferimento Java forza un’eccezione nel publisher. |
| `oldGenerationCompletionAndDoubleCancelCannotReleaseReplacementWaiter` | Conclusione tardiva e doppia cancellazione non toccano il waiter nuovo | Portato al confine TCP · `disconnect_racing_retired_completion_spares_the_replacement_waiter` tiene attive due generazioni con due backend. La disconnessione vecchia e due callback duplicati lasciano invariati waiter, esecuzione e capacità della sostituzione. Rust rappresenta la disconnessione con il rilascio del socket, mentre Java ripete `cancel` sul future. |
| `cancellationRacingCompletionDetachesExactlyOnce` | La gara cancellazione/conclusione detrae una sola attesa | Portato · `disconnect_racing_retired_completion_spares_the_replacement_waiter` avvia con una barriera la chiusura del socket e il rilascio della risposta vecchia. La risposta archiviata resta unica, il waiter nuovo resta attivo e alla sua conclusione le riserve tornano a zero. |

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `InvocationServiceCancellationTest.aKeyedRequestCancelledWhileBeingPreparedLeavesNoClaimAndNoRecord` | Una cancellazione prima della pubblicazione libera il claim senza record orfano | Portato al confine dell’ownership · `cancelling_unpublished_and_waiting_callers_releases_only_their_ownership` annulla un task con un claim non pubblicato e guard reali di esecuzione, input e waiter. Lo snapshot torna al valore precedente prima che il chiamante in attesa riusi la chiave e produca un solo dispatch. La sospensione del titolare è nel fixture: Rust risolve la funzione prima del claim e prosegue fino alla pubblicazione nello stesso poll. |

## Riproduzione

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*DispatchLifecycleAndCancellationTest' --tests '*ExecutionLifecycleTerminalTransitionTest' \
  --tests '*InvocationExecutionFactoryTest' --tests '*InvocationServiceCancellationTest' \
  --tests '*P07dWaiterAdmissionTest'

cargo test --locked --offline -p nanofaas-control-plane --test idempotency_ownership_review
cargo test --locked --offline -p nanofaas-control-plane \
  --lib administrative_expiry_closes_the_held_transport_and_archives_the_error
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --lib invocation::independent_review
cargo test --locked --offline --no-default-features --features async-queue,sync-queue \
  -p nanofaas-control-plane --test lifecycle_capacity
```

La prova di expiry attraversa il router reale e usa un socket outbound
su loopback. Mantiene un budget di registrazione valido. Dopo aver visto
il POST, porta la sweep all'istante di scadenza con il clock iniettato
nel test. Così distingue la scadenza amministrativa dai timer del
chiamante e dell'upstream senza aspettare il budget di produzione.
