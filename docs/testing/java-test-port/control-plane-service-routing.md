# Routing del servizio e mapping delle risposte

La scheda mappa 47 metodi Java di sei classi, con 50 casi passati
nella baseline locale. Le prove del [dispatch](control-plane-dispatch.md)
coprono il trasporto, quelle del [replay](control-plane-replay-waiters.md)
coprono la condivisione del risultato. Qui sono registrati i confini
che il servizio espone attraverso il routing, gli envelope e le metriche.

| Caso Java · `InvocationResponseMapperTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `terminalErrorReplayRetainsStatusAndRetryAfter` | Il replay conserva stato e hint dell'errore runtime | Equivalente · `callback_selected_status_headers_and_encoding_follow_java_source` esercita errore keyed, archivio con status e Retry-After |
| `terminalResponse_mapsTimeoutRecordToTimeoutResponse` | La risposta di un record terminale timeout conserva il suo ID | Equivalente · `queue_expiry_is_live_429_archived_200_and_get_retains_the_error` prova replay sync e async, separati dal 408 del singolo caller |
| `terminalResponse_regression_plainOutput_hasNullEnvelope` | Il replay di un output semplice ha campi envelope null | Equivalente · `local_keyed_replay_keeps_one_outcome_and_original_output` verifica il replay del valore. `fresh_zero_status_and_archived_null_are_encoded_separately` controlla la forma archivio |
| `toResponse_propagatesStatusCodeAndHeadersFromResult` | Status di funzione e header consentiti sopravvivono al mapping | Equivalente · `callback_selected_status_headers_and_encoding_follow_java_source` copre anche 404. I nomi degli header nel JSON seguono la normalizzazione approvata |
| `toResponse_regression_plainResult_hasNullEnvelope` | La risposta iniziale di un risultato semplice non inventa un envelope | Equivalente · i contratti M1 e `local_invoke_preserves_raw_arbitrary_precision_input_and_ignores_endpoint` esercitano output semplice e campi null |
| `toStatus_statusStringIsIndependentOfTheDefaultLocale` | Il GET usa valori di stato indipendenti dalla locale | Specifico Java per il cambio di locale. Rust emette stringhe di protocollo fisse; `queue_expiry_is_live_429_archived_200_and_get_retains_the_error` verifica `timeout` sul GET |
| `toStatus_propagatesStatusCodeAndHeadersFromSnapshot` | GET conserva status, header ed encoding del risultato leggibile | Equivalente · `callback_selected_status_headers_and_encoding_follow_java_source` verifica i campi dell'esecuzione keyed |
| `toStatus_regression_plainSuccess_hasNullEnvelope` | GET del risultato semplice mantiene null i campi di envelope | Equivalente · `local_keyless_status_is_compact_and_drains` |
| `terminalResponse_propagatesEncoding` | Conservare encoding nella risposta terminale | Equivalente · `callback_selected_status_headers_and_encoding_follow_java_source` controlla l'encoding anche nel terminale keyed |

| Caso Java · `InvocationServiceDispatchTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `invokeSync_existingSuccessfulExecution_returnsMappedResponseWithoutDispatch` | Riproporre un successo già selezionato senza invocare di nuovo | Equivalente · `local_keyed_replay_keeps_one_outcome_and_original_output` |
| `invokeSyncReactive_existingSuccessfulExecution_returnsMappedResponseWithoutDispatch` | Il front reattivo restituisce lo stesso risultato mantenuto | Equivalente al confine unico HTTP Rust · `concurrent_keyed_waiters_share_one_execution_and_replay_original_payload` |
| `invokeSync_existingTimeoutExecution_returnsTimeoutWithoutRedispatch` | Un timeout già archiviato torna con lo stesso ID | Equivalente · `queue_expiry_is_live_429_archived_200_and_get_retains_the_error` |
| `invokeSyncReactive_existingTimeoutExecution_returnsTimeoutWithoutRedispatch` | Il front reattivo conserva il timeout archiviato | Equivalente al confine unico HTTP Rust · stessa prova del replay timeout |
| `InvocationServiceDispatchTest.dispatch_whenExecutionRecordMissing_releasesSlotAndSkipsRouter` | Il dispatch tardivo con record assente non invia I/O e non trattiene una lease | Portato al tentativo fisico · `dispatch_after_record_removal_releases_the_acquired_lease_without_connecting` pubblica un record, acquisisce la lease e rimuove il record prima di invocare `spawn_attempt`. Verifica un solo rilascio, nessuna connessione, nessun esito del tentativo e risorse libere. `aborting_coordinator_keeps_input_charged_until_transport_future_is_dropped` verifica la connessione con record presente sullo stesso percorso. |
| `InvocationServiceDispatchTest.dispatch_whenRouterThrowsSynchronously_completesExecutionWithError` | Un guasto nella preparazione non lascia il caller aperto | Specifico Java per l'eccezione sincrona del mock. `s5_transport_failures_and_deadlines_release_ownership` copre gli errori Rust al confine di trasporto |
| `InvocationServiceDispatchTest.dispatch_poolMode_routesToPoolDispatcherAndCompletesSuccess` | EXTERNAL invoca l'endpoint e consegna il valore | Equivalente · contratto M1 `invoke-external-json` |
| `invokeSync_whenSyncQueueAndEnqueuerDisabled_dispatchesInline` | Un profilo diretto effettua il dispatch senza coda | Equivalente come percorso · `direct_concurrency_saturation_is_an_empty_429_without_leaks`. Il trasporto Rust ha un task proprietario distinto dal waiter |
| `invokeSync_whenSyncQueueGatewayMissingAndEnqueuerDisabled_dispatchesInline` | Gateway assente e accodamento disattivato lasciano operativo il profilo diretto | Equivalente al confine pubblico · i contratti M1 del core eseguono il binario senza gateway. Rust seleziona il profilo tramite configurazione |
| `invokeSync_whenSyncQueueDisabledAndEnqueuerEnabled_enqueuesAndWaitsForCompletion` | La coda per funzione consegna il risultato al chiamante sync | Equivalente · `feature_default_profile_routes_sync_invoke_through_the_engine` |
| `invokeSyncReactive_whenSyncQueueEnabled_usesSyncQueueOnly` | Il gateway sync governa il percorso quando attivo | Equivalente al confine HTTP · `default_sync_route_dispatches_through_the_shared_engine` e `depth_refusal_uses_live_headers_and_reuses_the_refused_key` |
| `invokeSync_whenSyncQueueEnabled_usesSyncQueueOnlyAndReturnsSuccess` | Il successo dal gateway restituisce il risultato sync | Equivalente · `default_sync_route_dispatches_through_the_shared_engine` |
| `invokeSyncReactive_whenSyncQueueRejects_emitsReactiveError` | Il rifiuto del gateway arriva al chiamante come 429 | Equivalente al confine HTTP · `estimated_wait_refusal_uses_the_shared_estimator` verifica status e indicatori del gateway |
| `invokeSync_andReactiveQueueTimeoutSurfaceTheSameContract` | I due ingressi Java danno lo stesso rifiuto di timeout | Equivalente al confine unico HTTP Rust · `queue_expiry_is_live_429_archived_200_and_get_retains_the_error` verifica 429 più header del waiter e semantica distinta del replay archiviato |
| `invokeSync_aWaiterTimeoutThenLateSuccess_leavesTheSuccessForTheReplay` | Timeout locale non sovrascrive il risultato condiviso | Equivalente · `caller_timeout_only_drops_its_waiter_and_the_keyed_replay_survives` e `late_callback_after_waiter_timeout_completes_the_shared_execution` |
| `invokeSyncReactive_aWaiterTimeoutThenLateSuccess_leavesTheSuccessForTheReplay` | Il front reattivo Java non cancella il risultato del proprietario | Equivalente al confine unico Rust · le stesse prove osservano timeout e risultato |
| `invokeAsync_staleIdempotencyMapping_createsOnlyOneFreshExecutionUnderContention` | Un binding esplicitamente abbandonato produce una sola nuova esecuzione | Portato al router · `abandoned_async_binding_has_one_winner_and_one_publication` parte da un binding marcato come recuperabile. Due richieste sovrapposte ricevono un solo nuovo ID e viene consegnato soltanto l’input del vincitore. |
| `invokeAsync_staleIdempotencyMapping_doesNotAllowReplacementBeforeWinnerIsPublished` | Il secondo caller attende la pubblicazione del claim vincente | Portato nella stessa prova · primo caller sospeso prima dell’enqueue, secondo poll esplicitamente pendente e contatori di riserva invariati. Dopo pubblicazione il secondo riceve l’ID del primo. |
| `invokeAsync_whenEnqueueRejects_removesCreatedExecutionRecord` | Il rifiuto async non trattiene il record | Equivalente · `queued_initial_cap_one_returns_generic_500_and_rolls_back` verifica rifiuto e azzeramento; la prova della coda piena verifica il 429 anticipato senza record aggiuntivo |
| `invokeSync_whenEnqueuerRejects_removesCreatedExecutionRecord` | Il rifiuto sync non trattiene il record | Equivalente per esito · `queue_size_one_refuses_a_second_pending_async_admission` verifica assenza di ownership incrementale per il rifiuto sync in FUNCTION_QUEUE |
| `invokeSyncReactive_whenSyncQueueRejects_removesCreatedExecutionRecord` | Il 429 del gateway libera riserve e claim | Equivalente · `depth_refusal_uses_live_headers_and_reuses_the_refused_key` |
| `invokeAsync_sameIdempotencyKeyWaitsForRejectedAdmissionBeforeCreatingReplacement` | Un secondo caller aspetta il rifiuto del primo prima di riprovare con la stessa chiave | Portato al router · `waiting_async_contender_reclaims_key_after_first_queue_rejection` tiene piena la coda della funzione. Il primo caller ottiene 429, il suo record scompare e, dopo lo svuotamento, il secondo ottiene un nuovo ID e consegna il proprio input. |

| Caso Java · `InvocationServiceEarlyRefusalTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aFullQueueRefusesBeforeAnExecutionIsBuilt` | Una coda piena rifiuta senza allocare un'invocazione | Portato al confine HTTP · `queue_size_one_refuses_a_second_pending_async_admission` mantiene identico lo snapshot di proprietà e non emette ID |
| `absentIdempotencyKeysUseTheSameEarlyRefusal` | Chiavi assenti o bianche seguono lo stesso rifiuto anticipato | Portato · la stessa prova verifica assenza, stringa vuota, spazi e tab sul percorso sync |
| `anIdempotentRequestStillReachesTheStoreWhenTheQueueIsFull` | Il replay di una risposta archiviata passa anche a coda piena | Portato · la fixture archivia una risposta, riempie la coda e verifica replay del primo ID, senza un nuovo POST né una nuova ammissione |
| `theSyncQueueKeepsOwningAdmissionWhenItIsLoaded` | Il gateway sync mantiene la decisione di ammissione | Equivalente al confine HTTP · `depth_refusal_uses_live_headers_and_reuses_the_refused_key` e `default_sync_route_dispatches_through_the_shared_engine` |
| `aRefusalIsDecidedOnTheCallingThread` | La decisione anticipata non viene spostata a un executor | Specifico Java per l'identità di thread. Le prove Rust verificano un 429 senza dispatch e senza nuove riserve |
| `anIdempotencyKeyStillMovesPreparationOffTheCallingThread` | In Java la chiave distingue il percorso che può attendere l'ammissione | Specifico Java per il confine thread/executor. Rust attende claim e timeout tramite notifica asincrona, verificata da `publishing_a_claim_wakes_callers_already_waiting_for_admission` |

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `FailureWithoutErrorDetailsTest.aFailureReportedWithoutErrorDetailsIsAnErrorForEveryReader` | Un callback senza dettagli deve risultare errore per tutti i lettori | Portato · `failure_without_error_details_becomes_unspecified_error` verifica 204 del callback, errore nel waiter e GET e replay prima e dopo il drenaggio fisico |
| `FailureWithoutErrorDetailsTest.aReplayReadsSuccessOrErrorFromTheStateNotFromTheErrorsPresence` | Lo stato terminale decide il risultato, indipendentemente dal campo error | Portato al replay HTTP · `archival_replay_uses_the_error_state_even_without_error_details` pubblica un esito interno ERROR con `error: null`, verifica il replay con il record ancora presente e dopo la sua rimozione, e controlla lo stesso stato tramite GET. `failure_without_error_details_becomes_unspecified_error` verifica la normalizzazione distinta del callback pubblico. |
| `InvocationPathAccountingTest.theTwoDoorsAreAccountedApart` | Ammissioni sync e async restano distinte | Equivalente · `queue_size_one_refuses_a_second_pending_async_admission` legge una ammissione sync e due async per la stessa funzione |
| `InvocationPathAccountingTest.aRefusalIsBookedAgainstTheDoorThatPaidForIt` | Un rifiuto incrementa il contatore per la route di provenienza | Equivalente · lo stesso test legge quattro rifiuti sync e uno async per la stessa funzione |
| `InvocationPathAccountingTest.aReplayIsOnlyCountedWhenAKeyFindsAnExecution` | Un nuovo claim non conta come replay | Equivalente · lo stesso test legge un replay sync e tre pubblicazioni in coda, una per ciascuna ammissione iniziale |
| `InvocationPathAccountingTest.theSyncQueueAdmitsAndRefusesThroughTheSameSeries` | Il gateway sync alimenta le serie di ammissione e rifiuto sync | Equivalente · `depth_refusal_uses_live_headers_and_reuses_the_refused_key` verifica metriche di ammissione, profondità e rifiuto |
| `ReactiveInvocationCoordinatorTest.clientTimeoutDoesNotCancelSharedCompletionFuture` | La scadenza del chiamante non tocca la conclusione condivisa | Equivalente · `caller_timeout_only_drops_its_waiter_and_the_keyed_replay_survives` |
| `ReactiveInvocationCoordinatorTest.aClientTimeoutDoesNotSettleTheRecordWhileItsDispatchIsStillInFlight` | Nessun esito terminale viene pubblicato mentre il trasporto è ancora in corso | Equivalente · `s1_waiter_timeout_keeps_execution_alive_and_releases_after_dispatch` controlla i campi in-flight dopo 408 |
| `ReactiveInvocationCoordinatorTest.exceptionalCompletionYieldsErrorResponseNotTimeout` | Un fallimento terminale è errore e non 408 del waiter | Specifico Java per la conclusione eccezionale della future; `s5_transport_failures_and_deadlines_release_ownership` distingue le risposte Rust di errore trasporto e deadline |
| `ReactiveInvocationCoordinatorTest.exceptionalCompletionStillReportsTheNodeThatRanTheExecution` | Un errore conserva l’attribuzione affidabile del nodo | Equivalente al confine HTTP · `offload_managed_errors_preserve_physical_attribution_on_buyer_replay` verifica il nodo su errore e replay quando esiste una ricevuta dell’incarnazione corrente, e l’assenza del nodo con prova mancante o ritirata. Rust usa un esito tipizzato anziché l’eccezione del future Java. |

## Riproduzione

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*InvocationServiceDispatchTest' --tests '*InvocationResponseMapperTest' \
  --tests '*InvocationServiceEarlyRefusalTest' --tests '*InvocationPathAccountingTest' \
  --tests '*ReactiveInvocationCoordinatorTest' --tests '*FailureWithoutErrorDetailsTest'

cargo test --locked --offline -p nanofaas-control-plane \
  --test retry_callback --test external_contract --test lifecycle_capacity --test local_dispatch
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features async-queue,sync-queue --test m3_async_queue --test m3_sync_queue \
  --test m3_queue_metrics --test retry_callback
```
