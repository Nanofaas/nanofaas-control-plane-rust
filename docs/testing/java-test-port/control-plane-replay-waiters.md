# Replay, idempotenza e scadenza dei chiamanti

Questa scheda confronta 25 metodi Java di otto classi del pacchetto service.
La baseline locale ha eseguito 26 casi, tutti passati. La
[scheda execution runtime](runtime-execution.md) copre i test Java
di libreria sullo store e sul ciclo di vita della chiave. Questa scheda
collega quei confini al risultato esposto dal servizio.

| Caso Java · `IdempotentRetentionContractTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aKeyOutlivesALongExecutionForItsTerminalWindowThenAllowsANewExecution` | Una chiave viva supera il TTL terminale, poi il completamento apre una nuova finestra di replay | Equivalente per composizione · `live_binding_outlives_the_terminal_ttl_and_replays_share_it` verifica il replay HTTP condiviso. `published_lifetime_is_max_lifetime_and_terminal_is_ttl_from_completion` verifica prima e dopo la scadenza con clock controllato |
| `theKeyStaysBoundAcrossInternalRetries` | Il binding conserva l'ID durante e dopo i tentativi | Equivalente · `keyed_retry_replay_does_not_dispatch_a_third_attempt` verifica lo stesso esito e due soli tentativi |
| `capacityEvictionLeavesABindingThatRepliesGoneInsteadOfReinvoking` | Un payload perso per budget lascia il binding e la risposta 410 | Equivalente · `keyed_async_replays_202_and_gone_410_after_outcome_eviction` verifica 410 con l'ID originale, più 404 sul GET dell'esito |
| `capacityEvictionRepliesGoneEvenWhenTheExecutionSettledBeforeItsClaimWasPublished` | Un esito precocemente perso non apre una seconda ammissione | Specifico dell'ordine Java. Rust pubblica record e claim nella stessa sezione critica prima di abilitare l'I/O. La prova Rust del payload non conservabile osserva 410 dall'API |
| `aLateSettleOfAReplacedExecutionDoesNotMarkTheCurrentBindingTerminal` | La vecchia esecuzione non può cambiare lo stato della nuova chiave | Equivalente · `stale_execution_ids_cannot_retombstone_or_reclaim_a_newer_binding` verifica che il binding nuovo resti vivo |
| `anExhaustedKeyBudgetRejectsNewKeyedAdmissionsBeforeDispatchAndKeepsReplaysServiceable` | Il budget rifiuta nuove chiavi e continua a servire quelle esistenti | Equivalente · `exact_key_capacity_serves_replays_at_saturation` |
| `concurrentReplaysOfASettledKeyAllGetTheSameExecutionWithoutNewOnes` | Replay concorrenti di un esito archiviato sono un'unica esecuzione | Portato · `concurrent_keyed_waiters_share_one_execution_and_replay_original_payload` prova otto replay concorrenti dopo l'archiviazione, tutti con esito originale e un solo POST al backend |

| Caso Java · `InvocationServiceAsyncReplayTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `invokeAsync_replaysArchivedSuccess_withoutNpe` | Replay 202 riporta successo e output originali | Equivalente · `keyed_async_live_replay_is_202_without_duplicate_dispatch_and_settled_replays_202` |
| `invokeAsync_replaysArchivedError_withoutNpe` | Replay 202 riporta il risultato di errore archiviato | Portato · `keyed_async_replays_the_archived_error_without_dispatching_again` parte da un errore 500 del backend e confronta stato, errore e ID con l'esecuzione originaria |
| `invokeAsync_replaysArchivedTimeout_withoutNpe` | Replay 202 riporta lo stato timeout e lo stesso ID | Portato al confine HTTP · `queue_expiry_is_live_429_archived_200_and_get_retains_the_error` scade una richiesta dalla coda sync e la ripropone via `:enqueue`. Il GET mantiene `QUEUE_TIMEOUT`; il replay async azzera i campi di dettaglio |
| `invokeAsync_replayOfArchivedOutcome_doesNotIncreaseAdmissionCounter` | Replay live o archiviati non consumano altre ammissioni | Portato · la prova del replay asincrono live e archiviato verifica un solo campione `function_admitted_total` e un solo POST al backend |
| `invokeAsync_concurrentReplayRacingLiveToSettledTransition_doesNotDuplicateExecution` | Letture prima e dopo la transizione conservano la stessa esecuzione | Equivalente al calendario della prova Java · la prova Rust controlla 202 queued, 202 success, medesimo ID e un unico POST |
| `invokeAsync_replayOfEvictedOutcome_throwsOutcomeGoneInsteadOfReEnqueueing` | L'esito assente ma associato alla chiave produce 410 | Equivalente · `keyed_async_replays_202_and_gone_410_after_outcome_eviction` |

| Caso Java · `P05WaiterTimeoutSharedOutcomeTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aShortWaiterArrivingBeforeALongWaiter_leavesTheRealSuccessForBoth` | La scadenza breve non conclude l'esecuzione né il chiamante successivo | Equivalente · `caller_timeout_only_drops_its_waiter_and_the_keyed_replay_survives` verifica 408, residuo in-flight e successo con lo stesso ID |
| `anErrorBackendAnswer_stillReachesTheLongWaiterAndTheReplay` | Un errore del backend raggiunge waiter lungo e replay dopo il timeout breve | Portato al router · `backend_error_reaches_the_long_waiter_and_replay_after_a_short_timeout` osserva il waiter lungo ancora attivo dopo il 408 e poi confronta errore, ID, status 503 e Retry-After del replay. Il backend riceve un solo POST. |
| `whenEveryWaiterTimesOut_theSharedExecutionStillConcludesForTheReplay` | La conclusione rimane osservabile quando il numero di waiter scende a zero | Equivalente · `late_callback_after_waiter_timeout_completes_the_shared_execution` verifica conclusione via callback dopo l'uscita del waiter e replay |
| `anOffloadedFailureAfterAShortWaiterTimeout_stillConcludesTheLocalAttempt` | Il fallimento del peer conclude anche dopo un timeout locale breve | Portato a processo · `remote_refusal_after_short_waiter_timeout_still_settles_the_owner` conferma che il 408 lascia l’esecuzione originale running. Poi il 429 del peer raggiunge l’owner e viene archiviato con lo stesso ID e Retry-After, senza un secondo POST. Java conclude il waiter eccezionalmente. |
| `aShortWaiterTimeoutAcrossARetry_leavesTheRealSuccessForTheLongWaiterAndReplay` | Un retry non interrompe la condivisione dopo timeout di un osservatore | Portato · `retry_after_keeps_the_long_waiter_and_replays_its_success` verifica lo stesso ID tra waiter breve, lungo e replay. La variante sync esercita lo stesso contratto con il gateway |
| `anExecutionLevelDeadline_concludesEveryObserverWithTheSameTerminal` | Una deadline dell’esecuzione seleziona un solo risultato per tutti i waiter | Portato al gateway · `queue_expiry_is_live_429_archived_200_and_get_retains_the_error` osserva entrambi i waiter attivi prima della scadenza, riceve due 429 di timeout e conferma l’esito canonico QUEUE_TIMEOUT. Un callback tardivo di successo lascia immutato l’archivio. |

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `IdempotencyOutlivesExecutionTest.aKeyShorterThanTheRecordDuplicatesTheExecution` | Riprodurre il rischio quando la chiave ha durata più breve del record vivo | Specifico della configurazione Java costruita dal test. In Rust chiave e record ricevono lo stesso limite di vita, che `live_binding_outlives_the_terminal_ttl_and_replays_share_it` confronta con il TTL più breve degli esiti |
| `R2ArchiveEvictionReplayRegressionTest.replayDuringOutcomeEvictionAndArchiveDoesNotBecomeANewExecution` | La perdita dell'esito durante la pubblicazione terminale non autorizza un altro dispatch | Equivalente al confine del router · `keyed_async_replays_202_and_gone_410_after_outcome_eviction` prova l'esito non conservabile e il 410. Rust rende terminale il binding con lo stesso lock che protegge l'archivio; il listener Java non esiste |
| `R3WaiterTimeoutSharedOutcomeRegressionTest.shortWaiterTimeoutDoesNotTurnTheSharedSuccessIntoATimeoutForReplays` | Il 408 del singolo chiamante non avvelena il replay | Equivalente · `late_callback_after_waiter_timeout_completes_the_shared_execution` controlla risultato e replay dopo 408 |
| `R4OffloadCompletionAfterWaiterTimeoutRegressionTest.offloadedResultArrivingAfterAShortWaiterTimeoutStillConcludesTheLocalAttempt` | Un risultato dal peer conclude l'esecuzione originale dopo la scadenza di un waiter | Portato · `offload_ready_assignment_crosses_http_once` trattiene un POST vero al seller, verifica il 408 e poi consegna successo all'owner e al replay con lo stesso ID |
| `WaiterTimeoutHttpContractTest.waiterTimeoutReturns408WithoutFunctionStatusMarker` | Il 408 contiene ID e stato timeout senza marcatore di risposta funzione, sia in locale sia con offload | Portato · l’oracolo `RetryWaiterAttributionTest` e `waiter_timeout_during_managed_retry_reports_the_last_confirmed_node` verificano l’attribuzione del primo tentativo nel 408 mentre il secondo è in corso. ID, continuazione dell’esecuzione, risultato del retry e replay sono verificati in entrambi i percorsi. `offload_ready_assignment_crosses_http_once` verifica il 408 senza nodo prima di una conferma. |
| `WaiterTimeoutHttpContractTest.timeoutExceptionFromSharedExecutionIsAnExecutionError` | Distinguere una failure terminale dall'attesa scaduta | Specifico della rappresentazione Java per eccezione del future. Il contratto Rust distingue 504 del trasporto e 408 del chiamante con `invoke-external-timeout` e le prove dei waiter |

## Confine fra timeout e scadenza amministrativa

La scadenza prima del limite massimo dell'esecuzione conserva il binding
e rende possibile il replay. Al raggiungimento di `maxLifetime` un
binding ancora pubblicato può scadere insieme all'esecuzione. Il nuovo
enqueue può avere un altro ID anche se il primo esito è ancora leggibile
via GET. La prova esplorativa Rust su `queued_execution_expires_and_releases_every_owner`
ha osservato quel comportamento, coerente con la policy del core Java
verificata da `IdempotencyKeyLifetimeTest`. Per l'oracolo
`invokeAsync_replaysArchivedTimeout_withoutNpe` il test pubblico Rust
usa quindi il timeout della coda prima di `maxLifetime`.

## Attribuzione durante un retry

Il [nuovo oracolo](../../../tools/java-oracles/RetryWaiterAttributionTest.java)
passa al gestore Java il risultato fallito del primo tentativo con una prova
di esecuzione già verificata. Il gestore Java attribuisce il nodo della
route, prepara il retry e conserva il nodo nel record. Il secondo tentativo
è ancora in volo quando il waiter HTTP con la stessa chiave riceve 408 con
`X-NanoFaaS-Execution-Node: worker-a`. Il caso originale inietta il nodo
direttamente. I riferimenti `DirectManagedDispatchTest` e `ReplicaDrainTest`
verificano separatamente che il risultato con prova derivi dal provider e
dalla ricevuta correlata.

La fixture Rust usa un provider Docker reale con API del motore e runtime
simulati in locale. Il primo tentativo riceve una ricevuta con ID, tentativo
e incarnazione correnti. Il secondo POST resta esplicitamente sospeso quando
il waiter riceve 408 con il nodo confermato dal primo. Il primo esito completo
può essere rilasciato all’avvio del retry. Il record conserva solo il nodo già
verificato nei profili offload. I due POST hanno numero di tentativo 1 e 2 e
la chiave mantiene lo stesso ID di esecuzione fino al replay.

La revisione DeepSeek ha individuato una perdita di attribuzione durante
la conclusione terminale. `waiter_timeout_reads_the_confirmed_node_after_terminal_settlement`
riproduce nello store l’ordine tra conferma terminale, rimozione del record
e lettura del nodo usata dal 408. Rust conserva il nodo nel record finché
esiste e può leggerlo dall’esito terminale già archiviato dopo il drenaggio.
La prova verifica anche che un risultato scartato per budget o scaduto
non prolunghi la conservazione del nodo. Se l’archivio manca o l’esito
terminale non contiene più un’attribuzione, il 408 può ancora omettere
il nodo dopo la rimozione. Java può leggerlo dal record tenuto dal waiter.
L’overlay OpenAPI one-shot documenta l’header per il 408 e per il 200
quando l’attribuzione è disponibile.

Per il nuovo oracolo, da questo repository con `JAVA_REFERENCE` puntato
a una copia di lavoro temporanea della revisione fissata e con JDK 25:

```sh
oracle=tools/java-oracles/RetryWaiterAttributionTest.java
dest="$JAVA_REFERENCE/platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/service/RetryWaiterAttributionTest.java"
(
  set -e
  test ! -e "$dest"
  cp "$oracle" "$dest"
  trap 'rm -f -- "$dest"' EXIT
  "$JAVA_REFERENCE/gradlew" -p "$JAVA_REFERENCE" --offline -PjavaVersion=25 \
    :control-plane:test --tests '*RetryWaiterAttributionTest' \
    --tests '*WaiterTimeoutHttpContractTest' \
    --tests '*DirectManagedDispatchTest.providerEvidenceWinsOverUntrustedResponseHeaders' \
    :container-deployment-runtime:test \
    --tests '*ReplicaDrainTest.handlerHeadersCannotInventExecutionWithoutMatchingPhysicalProof'
)
```

## Riproduzione

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*IdempotentRetentionContractTest' --tests '*IdempotencyOutlivesExecutionTest' \
  --tests '*InvocationServiceAsyncReplayTest' --tests '*P05WaiterTimeoutSharedOutcomeTest' \
  --tests '*R2ArchiveEvictionReplayRegressionTest' --tests '*R3WaiterTimeoutSharedOutcomeRegressionTest' \
  --tests '*R4OffloadCompletionAfterWaiterTimeoutRegressionTest' --tests '*WaiterTimeoutHttpContractTest'
./gradlew --offline -PjavaVersion=25 :execution-runtime:test \
  --tests '*IdempotencyKeyLifetimeTest'

cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features async-queue,sync-queue --test m3_async_queue --test m3_sync_queue
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload-runtime-preview,forecasting,p2p-discovery \
  --lib offload_ready_assignment_crosses_http_once
```
