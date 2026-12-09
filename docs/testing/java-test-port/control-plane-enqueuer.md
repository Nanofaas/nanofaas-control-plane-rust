# Ammissione, accodamento e consegna al worker

La scheda copre 35 metodi Java di `controlplane.service`. Il gateway Rust
crea i ticket, il motore riserva e rilascia spazio in coda, il registro
possiede i lease di dispatch e il coordinatore conclude l'esecuzione.
Le prove HTTP su loopback osservano l'esito e le risorse attraverso questi
confini. Le prove del motore isolano gli interleaving con un clock controllato.

## EngineInvocationEnqueuerTimingTest

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `retryPreservesDueTimeAndAdmissionClockAndCap` | Ritardo, istante d'ingresso e cap per funzione hanno ruoli distinti | Portato al gateway · `gateway_tickets_preserve_admission_eligibility_and_retry_deadlines` parte da un tentativo HTTP realmente inviato, completa con un callback di errore e legge il retry pubblicato. Verifica stesso ID e generazione, nuovo numero di tentativo, ammissione entro il callback, eleggibilità nel range di jitter configurato e cap per funzione pari a 10. |
| `terminalDuringInsertionRemovesPublishedTicket` | Un risultato terminale concorrente rimuove il retry pubblicato | Portato al publisher · `retry_publication_rejects_stale_attempts_and_reclaims_tickets_after_terminal_selection` forza la conclusione dopo che il publisher ha preso in carico il retry. Il contatore di inserimento sale, il controllo finale rimuove il ticket dalla coda e l’esito terminale rimane quello già scelto. Nessun grant e nessuna riserva residua. |
| `terminalBeforeInsertionRefusesWithoutPublishing` | Una richiesta già conclusa non pubblica un ticket | Portato al publisher · `retry_publication_rejects_stale_attempts_and_reclaims_tickets_after_terminal_selection` conclude l’esecuzione prima di chiamare il publisher e verifica contatore di inserimento fermo, zero ticket e stato terminale intatto. |
| `initialAdmissionUsesTheInjectedClock` | La prima ammissione usa lo stesso istante per ingresso ed eleggibilità | Portato al gateway · `gateway_tickets_preserve_admission_eligibility_and_retry_deadlines` legge il ticket iniziale pubblicato dal router per entrambi i profili e verifica che ammissione ed eleggibilità siano comprese fra gli istanti monotoni osservati, senza ritardo deliberato. Il clock Java iniettato permette di verificare un istante esatto comune. |
| `syncWithoutGatewayNeverFallsBackIntoFunctionQueue` | Il retry sync senza gateway non entra nella coda per funzione | Equivalente · `sync_queue_without_gateway_refuses_retry_after_a_transport_failure` e `sync_queue_without_gateway_refuses_a_callback_prepared_retry` |
| `wrongAttemptIsRefusedBeforePublication` | Un tentativo superato non ripubblica lavoro | Portato al confine del callback · `retry_publication_rejects_stale_attempts_and_reclaims_tickets_after_terminal_selection` invia un esito del tentativo 1 quando il retry 2 è già preparato. Il callback obsoleto non conclude l’esecuzione, non consuma il retry preparato e non pubblica ticket. |

## EngineSyncQueueGatewaySettlementTest

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `dispatchDuringAdmissionSettlesDepthAndRecordsWaitSample` | La consegna può liberare la riserva prima della fine dell'ammissione e registra il campione di dispatch | Portato al gateway · `dispatch_during_fresh_admission_settles_reservation_and_wait_sample` esegue un pass reale del motore prima che il gateway conti l’ammissione. Controlla la riserva da uno a zero, il grant, un’ammissione, il nuovo campione e il reset della storia per funzione. Il test Java simula il pass nel mock del motore. |
| `timedRetryPreservesAdmissionTimeAndQueueDeadline` | Istanti di ammissione, eleggibilità e scadenza restano distinti | Portato al gateway · `gateway_tickets_preserve_admission_eligibility_and_retry_deadlines` cattura il ticket sync del retry e verifica ammissione, eleggibilità e deadline calcolata dalla finestra di attesa del gateway. Il profilo FunctionQueue non assegna una deadline di coda. |
| `aRetryThatCannotStartBeforeItsQueueDeadlineIsRefused` | Un retry che diventa eseguibile alla scadenza o dopo non viene pubblicato e conserva l’errore precedente | Portato al gateway · `sync_retry_at_or_after_its_gateway_deadline_preserves_the_original_error` esegue entrambi i casi con clock deterministico e verifica un solo TIMEOUT, nessuna ammissione o consegna e rilascio degli input. `delayed_retry_reaching_its_queue_deadline_preserves_the_previous_answer` copre anche il caso oltre la scadenza via HTTP, dove controlla l’unico POST e il GET canonico. |
| `rejectedAdmissionLeavesNoReservation` | Il rifiuto lascia intatti le riserve e gli input | Rafforzato · `depth_refusal_uses_live_headers_and_reuses_the_refused_key` mantiene una richiesta fisica aperta e una in attesa, confronta gli snapshot e riusa la chiave. Il rifiuto Java viene iniettato dal motore, mentre la prova Rust passa per il limite di profondità del gateway |
| `retryUsesCapturedGenerationRatherThanReplacement` | Un retry della vecchia registrazione non passa alla funzione nuova | Portato al gateway · `sync_retry_cannot_publish_into_a_same_name_replacement` sostituisce la registrazione prima della pubblicazione, conserva l’errore originario e verifica che la nuova generazione possa accodare il proprio lavoro. Il mock Java cattura il ticket originario. Il motore Java reale respinge una generazione inattiva. |

## ExecutorBackedInvocationEnqueuerTest

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `delayHoldsNoLeaseAndDispatchesOnlyFromWorker` | L'attesa trattiene l'input senza occupare il lease fisico | Equivalente · `retry_wait_retains_logical_and_input_ownership_without_capacity` |
| `lateExecutorRejectionCallsCallbackOnce` | Un rifiuto successivo all’ammissione conclude il lavoro una volta sola | Portato al lifecycle del motore · `submit_failure_releases_the_lease_before_rejection_and_finishes_the_reservation` verifica il rilascio del lease prima dell’unico rifiuto, nessuna consegna e una sola distruzione del payload. Ulteriori passaggi e la vecchia scadenza lasciano invariato l’esito. Java inietta il rifiuto nel proprio executor. |
| `schedulingFailureReturnsFalseWithoutCallback` | Un rifiuto prima della pubblicazione resta in carico al chiamante | Equivalente nel risultato · `global_and_per_function_caps_refuse_with_the_owned_entry` restituisce l'entry al chiamante. Il fallimento del timer iniettato Java è specifico della sua implementazione |
| `reservationBoundsWaitingAndExecutorQueuedJobs` | Anche il lavoro già assegnato al worker resta nel limite finché passa di proprietà | Equivalente · `reservation_survives_claim_and_submitting_for_the_global_cap` |
| `capacityRefusalCallsCallbackWithoutDispatch` | Se il profilo direct non può ottenere un lease, il retry conserva la risposta precedente | Equivalente · `retry_capacity_refusal_preserves_the_failed_callback_answer` |
| `backwardClockAtTimerAndWorkerRearms` | Il lavoro non parte prima della scadenza prevista | Equivalente per l'invariante · `backward_clock_during_acquisition_returns_the_ticket_to_the_delayed_set`. I timer del percorso direct usano tempo monotono |
| `farFutureUsesFiniteChunks` | Il timer usa un'attesa finita anche per un lavoro molto lontano | Equivalente per l’invariante · `idle_budget_uses_safety_bounds_and_rounds_up_sub_millisecond_events` isola un ticket differito di un anno e verifica il limite di attesa del worker. `removed_far_future_work_leaves_no_index_or_payload_retention` verifica il rilascio dopo la rimozione. Il quantum di un giorno appartiene al timer Java. |
| `removalCancelsAndReplacementCannotReviveJob` | Eliminazione e nuova registrazione non riesumano il vecchio lavoro | Portato al confine HTTP · `removing_and_reregistering_a_function_cannot_revive_its_waiting_retry` osserva il retry pendente, elimina e registra nuovamente lo stesso nome con un altro endpoint, poi attende oltre il termine originario. Verifica una chiamata per endpoint, ID distinti, esito stabile e risorse liberate. Il core direct conserva il 503 originario; la coda restituisce `FUNCTION_REMOVED` per il ticket rimosso. Java forza a mano il callback del timer cancellato. |
| `generationChangeBetweenTimerAndWorkerRefuses` | Un cambio di generazione tra claim e lease invalida il lavoro | Equivalente per l'invariante · `only_the_active_generation_admits_and_old_release_does_not_touch_replacement` e `removal_during_lease_acquisition_releases_the_lease_without_submit` |
| `shutdownDuringFutureInstallationCancelsIt` | Lo shutdown raggiunge un retry appena programmato | Portato al confine di pubblicazione · `shutdown_during_retry_publication_refuses_the_ticket_and_releases_input` forza lo shutdown reale tra la presa in carico del retry e il motore. Verifica zero ticket o grant, chiusura del canale, rifiuto di nuove ammissioni e rilascio degli input. `shutdown_cancels_a_waiting_retry_and_releases_ownership` copre anche il coordinatore direct in attesa. Java inietta lo shutdown dentro l’installazione del timer. |
| `timerFiringBeforeScheduleReturnsSubmitsOnlyOnce` | Risvegli ripetuti non provocano una seconda consegna | Portato al worker · `repeated_worker_wakes_dispatch_one_eligible_delayed_ticket` esegue un pass prima dell’eleggibilità, invia due segnali al confine e forza un altro pass dopo il rilascio del lease. Verifica una sola acquisizione, consegna e restituzione. Rust può accorpare i due segnali iniziali. Java invoca due volte il callback prima del ritorno di `schedule`. |
| `synchronousDispatchFailureReleasesLeaseAndRejects` | Il fallimento di consegna restituisce lease e riserva | Equivalente · `submit_failure_releases_the_lease_before_rejection_and_finishes_the_reservation` |
| `shutdownDuringPostinsertCheckDoesNotReturnFalseAfterCallback` | Esiste un solo responsabile della conclusione nella gara con shutdown | Portato al router · `shutdown_after_fresh_queue_insertion_returns_one_closed_response` forza lo shutdown dopo l’inserimento SyncQueue. Verifica una sola ammissione interna, un 503 al chiamante, nessun invio o rifiuto di policy, coda e input liberi e nessuna chiave trattenuta. Il booleano e il callback separati appartengono all’executor Java. |
| `terminalCancellationReleasesQueuedInputOnceWithoutRejection` | La cancellazione terminale rilascia l'input senza sostituire l'esito | Equivalente per composizione · `terminal_callback_stops_a_pending_retry` controlla l'esito e gli owner, `each_settlement_removes_the_terminal_lookup_and_cannot_release_twice` una sola liquidazione nel motore |
| `cancellationDuringExecutorSubmissionKeepsTheBoundUntilAcceptance` | La cancellazione non restituisce la quota mentre la consegna è ancora in corso | Equivalente · `terminal_removal_during_submit_finds_the_published_retry_and_leaves_submitting` e `reservation_survives_claim_and_submitting_for_the_global_cap` |
| `terminalBeforeAdmissionNeverSchedules` | La conclusione precede ogni nuova programmazione | Portato al confine direct · `direct_terminal_selection_blocks_retry_publication_for_the_same_attempt` conserva vivo il record terminale e consegna un errore tardivo dello stesso tentativo. Verifica zero incrementi di retry, enqueue, rifiuto e dispatch, conserva l’esito originale e rilascia gli input alla chiusura. `direct_retry_preparation_counts_enqueue_and_retry_once` è il controllo positivo per un tentativo ancora attivo. |
| `cancellationAfterLeaseAcquisitionReleasesThatLease` | La rimozione tra acquisizione e consegna restituisce il lease | Equivalente · `removal_during_lease_acquisition_releases_the_lease_without_submit` |
| `executorExceptionAndErrorBothRejectAndReleaseInputOnce` | Errore e panic in consegna non trattengono risorse | Equivalente · `submit_failure_releases_the_lease_before_rejection_and_finishes_the_reservation` e `submit_panic_releases_the_lease_and_finishes_the_reservation` |
| `throwingRejectionCallbackCannotStrandOtherJobsAtShutdown` | Una finalizzazione fallita non blocca il drenaggio degli altri lavori | Portato per l’invariante di drenaggio · `dispose_drains_all_delayed_work_when_removal_callbacks_panic` usa il motore reale e una fixture di dispatch con due callback in panic. Verifica una chiamata e un rilascio per lavoro, nessun invio, nessuna riserva e nessun indice pendente. Java trattiene le eccezioni; al termine del drenaggio Rust propaga il primo panic interno. La prova non avvia il worker. |
| `rearmingWorkerKeepsEveryOverlappingExecutorSubmissionReserved` | Una consegna concorrente non rende riusabile prima del tempo l’ultimo posto | Portato per l’invariante delle riserve · `overlapping_submit_callbacks_keep_both_reservations_until_each_settles` forza due consegne distinte sovrapposte, rifiuta il terzo ticket a cap pieno e verifica che la conclusione interna lasci intatta la riserva esterna. Il riarmo ricorsivo della stessa consegna è specifico dell’executor Java. |

## NoOpInvocationEnqueuerTest

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `noOpReturnsEnumSingleton` | Rappresentazione del provider inattivo | Specifico Java · Rust seleziona il profilo di ammissione via enum e feature, senza identità di un oggetto singleton |
| `enabledReturnsFalse` | L'async disabilitato si ferma prima dell'ammissione | Equivalente · `async_disabled_answers_501_before_admission` controlla status, assenza di ID e snapshot invariati |
| `enqueueThrows` | Invocare un percorso async disabilitato produce un errore esplicito senza effetti | Equivalente al confine HTTP · `async_disabled_answers_501_before_admission`. La classe dell'eccezione è specifica Java |
| `admissionDoesNotExposeDispatchOwnership` | Il profilo direct non espone un lease attraverso l'API di ammissione | Evidenza strutturale e prova di profilo · `feature_defaults_choose_the_registered_strategy_set`. Il lease resta nel registro di capacità. Il controllo Java nomina metodi via reflection |

## Riproduzione locale

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*EngineInvocationEnqueuerTimingTest' \
  --tests '*EngineSyncQueueGatewaySettlementTest' \
  --tests '*ExecutorBackedInvocationEnqueuerTest' \
  --tests '*NoOpInvocationEnqueuerTest'
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features async-queue,sync-queue --test m3_async_queue --test m3_sync_queue \
  --test retry_scheduling
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib scheduler_engine
```
