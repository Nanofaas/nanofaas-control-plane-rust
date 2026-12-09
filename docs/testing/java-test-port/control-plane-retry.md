# Retry e backoff del servizio di invocazione

La scheda confronta 28 metodi Java di cinque classi, per 43 casi passati
nella baseline locale. Il profilo diretto del core Rust, la coda per
funzione e il gateway sync sono confini distinti. Un artefatto con lo
scheduler a code e profilo DIRECT può rifiutare la pubblicazione del
retry secondo il modello Java del relativo artefatto. Il test Java
`RetryBackoffIntegrationTest` usa le strategie disponibili nel proprio
classpath e un dispatcher controllato. Le prove Rust nominate sotto
passano dal router e da un backend HTTP simulato su loopback.

| Caso Java · `InvocationServiceCoreRetryTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `zeroRetries_immediateSuccess_singleAttempt` | Con zero retry un successo fa un solo tentativo | Equivalente · `s5_transport_failures_and_deadlines_release_ownership` copre il successo, mentre `unmarked_plain_text_keeps_whitespace` usa maxRetries zero e asserisce un solo POST tramite la fixture |
| `zeroRetries_definitiveFailure_singleAttempt` | Con zero retry un errore chiude subito | Equivalente · `keyed_async_replays_the_archived_error_without_dispatching_again` osserva errore e unico POST nella coda; il contratto core `invoke-external-500` copre status ed envelope |
| `oneRetry_errorThenSuccess` | Un errore recuperabile ammette un solo secondo tentativo | Equivalente · `retry_after_keeps_the_long_waiter_and_replays_its_success` verifica il recupero con maxRetries uno |
| `oneRetry_definitiveFailureAfterExhaustion` | Due tentativi falliti restituiscono l'ultimo errore | Equivalente · `retry_records_original_admission_and_only_the_final_attempt_latency` verifica due POST, 503 terminale e una conclusione |
| `threeRetries_errorThenSuccess_atMostFourAttempts` | Il budget consente il successo all'ultimo tentativo | Portato · `default_max_retries_recovers_on_the_fourth_attempt` riceve tre HTTP 503 e restituisce il successo del quarto POST con lo stesso ID, trace e input. I quattro tentativi conservano la numerazione e le riserve tornano a zero nei profili core e con coda. |
| `threeRetries_definitiveFailure_neverExceedsFourAttempts` | Tre retry portano al massimo a quattro POST | Equivalente · `default_max_retries_produces_four_attempts_with_preserved_identity` |
| `executorShutdown_terminatesTheRequestWithoutOrphanedQueuedState` | Uno scheduler dei retry indisponibile conclude la richiesta senza lasciare lavoro orfano | Equivalente per l’invariante · `direct_profile_refuses_retry_after_a_transport_failure` verifica un solo POST, esito terminale ERROR e zero retry pendenti nell’artefatto async con profilo Direct. `shutdown_during_retry_publication_refuses_the_ticket_and_releases_input` copre anche il diverso punto in cui lo shutdown avviene durante la pubblicazione. Java spegne l’executor prima del primo dispatch. |
| `poolSaturation_terminatesTheRequestWithoutOrphanedQueuedState` | Un rifiuto per saturazione conserva il risultato e libera le riserve | Equivalente al confine di rifiuto · `default_direct_retry_budget_is_bounded_and_terminal_callback_reclaims_a_slot` prova cap del retry diretto, mentre `retry_capacity_refusal_preserves_the_failed_callback_answer` verifica esito e ownership. Il pool Java è un'implementazione diversa |
| `manyImmediateRetries_doNotOverflowTheStack` | Fallimenti immediati e ripetuti non usano ricorsione | Specifico dell'implementazione Java per il completamento sincrono del future. Rust attende i tentativi in un ciclo e limita la durata e il budget. Il carico artificiale di 20.001 fallimenti non è stato ripetuto |

| Caso Java · `InvocationServiceRetryTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `InvocationServiceRetryTest.completeExecution_withRetry_doesNotCompleteTheFuture` | Il retry lascia il chiamante in attesa | Equivalente · `retry_eligible_callback_failure_does_not_notify_the_caller` |
| `InvocationServiceRetryTest.completeExecution_afterMaxRetries_completesTheFuture` | Il fallimento definitivo conclude il risultato condiviso | Equivalente · `default_max_retries_produces_four_attempts_with_preserved_identity` |
| `InvocationServiceRetryTest.completeExecution_withSuccess_completesImmediately` | Un successo conclude subito il chiamante | Equivalente · `callback_completes_held_caller_and_keeps_capacity_until_drain` |
| `InvocationServiceRetryTest.retry_preservesExecutionId` | Identità di esecuzione stabile fra tentativi | Equivalente · la prova dei quattro tentativi confronta gli ID del POST |
| `InvocationServiceRetryTest.retry_clearsIdempotencyKey` | Il retry non inoltra di nuovo la chiave iniziale | Equivalente · la prova dei quattro tentativi verifica l'header sul solo POST iniziale |
| `invokeAsync_whenEnqueuerDisabled_throwsAsyncQueueUnavailableException` | L'API asincrona disattivata risponde 501 | Equivalente al confine pubblico · `async_disabled_answers_501_before_admission` |
| `invokeAsync_whenQueueUnavailable_doesNotLeakExecutionOrIdempotencyEntry` | Il rifiuto prima del dispatch non lascia binding o esecuzione | Portato al confine pubblico · `async_disabled_answers_501_before_admission` usa una chiave e verifica che tutto lo snapshot di proprietà resti identico dopo 501. Il caso di gateway attivo che rifiuta è verificato separatamente da `async_gateway_refusal_is_generic_429_without_sync_headers` |
| `invokeAsync_existingExecution_returnsQueuedWithoutReenqueue` | Un replay asincrono vivo restituisce ancora 202 queued, senza riallocare | Equivalente · `keyed_async_live_replay_is_202_without_duplicate_dispatch_and_settled_replays_202` |

| Caso Java · `RetryBackoffIntegrationTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `retryHonorsHintAndPreservesIdentity` | Attendere Retry-After, rilasciare la capacità nel backoff, conservare ID e tentativi | Portato al confine HTTP · `retry_after_keeps_the_long_waiter_and_replays_its_success` e la variante sync osservano l'attesa monotona fra i due POST, capacità libera e un solo retry |
| `persistentFailureStopsAfterFourAttempts` | Anche il ritardo richiesto dal backend rispetta il budget di tre retry | Equivalente al confine HTTP · `default_max_retries_produces_four_attempts_with_preserved_identity` copre core e coda per funzione, con header e quattro POST. Nel gateway sync sono verificati separatamente retry accettato e scadenza |
| `functionSelected429IsOneSuccessfulEnvelope` | Una risposta scelta dalla funzione resta successo, anche con 429 | Equivalente · `marked_function_status_responses_are_never_retried` verifica 429 e 500 marcati |
| `administrativeExpiryRetiresWaitingRetry` | L'expiry della richiesta annulla un retry pendente | Equivalente al confine dello store · `administrative_expiry_keeps_its_answer_after_duplicate_retry_refusals` e `delayed_retry_cannot_start_after_lifetime_before_the_next_maintenance_tick` coprono esito e divieto di invio tardivo |
| `shortWaiterBudgetDoesNotCancelSharedCompletion` | Il 408 del waiter breve non annulla retry, chiamante lungo o replay | Portato · la prova del backoff HTTP ottiene 408 prima del secondo POST, poi successo e replay con stesso ID. È esercitata nel core, nella coda per funzione e con gateway sync |
| `connectionFailureRecoversAfterLocalBackoff` | Un guasto di trasporto recupera dopo il backoff locale | Portato · `connection_closed_before_headers_recovers_after_local_backoff` chiude il primo socket prima degli header e verifica il successo sul secondo, il payload stabile e l'intervallo minimo del backoff. È esercitata nel core e nella coda per funzione |
| `aRetryDueAfterTheExecutionsLifetimeConcludesWithTheFunctionsAnswer` | Non pubblicare un retry impossibile nel tempo residuo e preservare la risposta | Equivalente · `retry_due_at_or_after_lifetime_is_not_scheduled` verifica il confine e il mantenimento dell'hint |
| `aRetryTheQueueDeadlineWouldExpireConcludesWithTheFunctionsAnswer` | Retry-After oltre il limite di attesa restituisce il 429 originale con hint | Portato · `delayed_retry_reaching_its_queue_deadline_preserves_the_previous_answer` usa un backoff locale che rientra nel limite e un hint che lo supera. Verifica header, archivio, metriche del rifiuto e nessun secondo POST |

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `InvocationServiceRetryQueueFullTest.retryWithQueueFull_completesFutureWithError` | Un retry rifiutato lascia l'errore che lo ha causato | Equivalente al confine di pubblicazione · `retry_enqueue_refusal_reclaims_pending_slot_before_old_transport_drains` verifica rifiuto nella coda, errore e proprietà fisica rimasta al primo tentativo |
| `InvocationServiceRetryQueueFullTest.retryWithQueueFull_afterSuccessfulRetries_completesFuture` | Dopo un retry ammesso, un rifiuto successivo conserva il secondo errore | Portato · `a_full_queue_refuses_the_second_retry_and_preserves_its_error` trattiene il secondo POST, occupa l’unico posto in coda con un altro ticket e invia il callback per il tentativo 2. Il 503 con codice e messaggio del callback resta archiviato. Il backend riceve solo i due POST originali e il ticket indipendente. A coda libera lo stesso callback avvia il terzo tentativo dell’invocazione originale. |
| `MarkedResponseCallbackOrderTest.httpAndCallbackPublishTheSameOutputInBothOrders` | Lo stesso 202 marcato è equivalente via HTTP e callback, con replay stabile | Portato · `marked_http_and_callback_publish_the_same_keyed_result_in_both_orders` forza entrambi gli ordini, confronta envelope e replay e verifica il singolo POST. I nomi di header nell'envelope seguono la normalizzazione approvata |

## Riproduzione

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*InvocationServiceCoreRetryTest' --tests '*InvocationServiceRetryTest' \
  --tests '*InvocationServiceRetryQueueFullTest' --tests '*RetryBackoffIntegrationTest' \
  --tests '*MarkedResponseCallbackOrderTest'

cargo test --locked --offline -p nanofaas-control-plane \
  --test retry_scheduling --test retry_callback
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features async-queue,sync-queue --test retry_scheduling --test retry_callback \
  --test m3_sync_queue --test m3_async_queue
```
