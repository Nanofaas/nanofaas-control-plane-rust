# Conclusione delle invocazioni e pubblicazione dei retry

Questa scheda confronta 50 metodi Java di sette classi del pacchetto
service. I 50 casi della baseline hanno superato la suite locale.
La [scheda dello scheduler](runtime-scheduler.md#coordinatore-dei-tentativi)
copre anche i casi di libreria su tentativi e retry. La [scheda del
dispatch](control-plane-dispatch.md) tratta la risposta del trasporto.

Nel port Rust il risultato logico e la proprietà del trasporto hanno
cicli di vita distinti. I test su callback e timeout del singolo
chiamante non equivalgono automaticamente a test su una scadenza
condivisa o sul rilascio del trasporto.

| Caso Java · `ExecutionCompletionHandlerAdministrativeExpiryTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aRecordThatNeverDispatchesExpiresWithoutReleasingAnySlot` | Expiry senza dispatch non restituisce uno slot non acquisito | Equivalente per composizione · `background_retention_expires_unstarted_execution_without_requests` esercita la rimozione in background; `timer_administrative_expiry_observes_exact_boundary_once_without_waiters` verifica il solo campione terminale |
| `aStuckDispatchExpiresReleasingItsSlotExactlyOnceAndConcludesTheWaiter` | Una scadenza amministrativa conclude il waiter e libera la risorsa reale | Portato. `AdministrativeExpiryDrainTest` e `administrative_expiry_closes_the_held_transport_and_archives_the_error` verificano `error` con `EXECUTION_EXPIRED` ed esercitano separatamente l’archiviazione e il rilascio fisico. |
| `anExecutionTimeoutDoesNotStopAdministrativeExpiryFromConcludingTheSharedFuture` | Un record marcato timeout con future ancora aperta può concludersi per expiry | Specifico dell'intermedio Java · Rust seleziona e pubblica il risultato condiviso nella stessa transizione. La scadenza del singolo waiter resta indipendente |
| `administrativeExpiryWinsOverDuplicateLateRetryRefusal` | Due rifiuti tardivi non sostituiscono la scadenza del record | Portato · `administrative_expiry_keeps_its_answer_after_duplicate_retry_refusals` prepara un retry reale, avanza il clock, verifica la stessa risposta nel waiter e nell'archivio e la liberazione della prenotazione |

| Caso Java · `ExecutionCompletionHandlerOffloadTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `offloadedSuccessCompletesWithoutRetry` | Successo remoto termina senza retry locale | Equivalente al confine pubblico · `offload_ready_assignment_crosses_http_once` prova risultato remoto e singolo dispatch |
| `offloadedFunctionErrorCompletesWithoutRetry` | Errore applicativo remoto è terminale | Portato al confine HTTP · `offload_cloud_dispatch_and_direct_fallback_keep_origin_id` conserva HTTP 503 e il codice remoto `OVERLOADED`. Con tre retry configurati il contatore resta invariato e si osserva un solo POST remoto, senza dispatch locale per quella richiesta. |
| `offloadInfraFailureCompletesExceptionallyWithoutRetry` | Fallimento infrastrutturale remoto non effettua retry né fallback locale | Portato al confine HTTP · il fixture `offload_cloud_dispatch_and_direct_fallback_keep_origin_id` chiude il trasporto remoto dopo la selezione della route, con capacità locale verificata disponibile. L’invocazione e il replay restituiscono 502 `OFFLOAD_FAILED` con lo stesso ID, un solo POST remoto, nessun invio locale e nessun nuovo retry. Java rappresenta questo risultato con un future eccezionale. |
| `ordinaryErrorStillRetries` | Un errore ordinario permette il retry | Equivalente · `retry_recovers_on_the_second_attempt` prova errore e recupero |
| `retrySchedulingErrorConcludesInsteadOfParkingTheRecord` | Rifiuto dello scheduler conclude con errore senza record appeso | Equivalente per esito · `retry_publication_refusal_is_error_without_start` verifica rifiuto restituito dallo scheduler Rust. L'eccezione Java iniettata non è un esito dell'API Rust |

| Caso Java · `ExecutionCompletionHandlerSlotReleaseTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `completeExecution_duplicateTerminalCallback_releasesDispatchSlotOnlyOnce` | Una callback duplicata non restituisce capacità due volte | Equivalente per ownership · `callback_completes_held_caller_and_keeps_capacity_until_drain` verifica che le callback concludano una volta e solo il drenaggio rilasci la capacità |
| `completeExecution_retryResetsSlotReleaseForNextAttempt` | Il secondo tentativo ha una propria risorsa fisica | Equivalente · `callback_retry_uses_fresh_capacity_and_fences_old_attempt_while_both_transports_drain` verifica le due prenotazioni |
| `dispatch_staleCallbackAfterRetryReset_doesNotConsumeNextAttemptRelease` | Una callback stantia non consuma il rilascio del nuovo tentativo | Equivalente · la prova dei due trasporti verifica fence e rilascio separato |
| `completeExecution_publicCallbackWithStaleAttempt_doesNotMutateNextAttempt` | La callback HTTP vecchia non cambia esito o capacità | Equivalente · `stale_positive_attempt_does_not_mutate_the_execution` |
| `completeExecution_withoutAttemptUsesCurrentAttemptInsideCompletionLock` | In assenza di numero esplicito, selezionare il tentativo in modo atomico | Equivalente per effetto · `unspecified_attempt_values_use_legacy_completion` verifica il successo HTTP senza numero. Le due prove di rientro nello scheduler consegnano un callback senza numero durante la pubblicazione del tentativo 2: chiudono quel tentativo se i retry sono esauriti, oppure accodano solo il tentativo 3. Java inietta il cambio durante la lettura del task. |
| `completeExecution_afterASyncTimeout_releasesTheSlotAndOnlyThenSettles` | Un record già terminale nel trasporto conserva l’esito e rilascia lo slot una sola volta | Specifico dello stato intermedio iniettato da Java · `ExecutionFixtures.timeOut` forza `TIMEOUT` su un record con trasporto in corso e lascia aperta la pubblicazione. Il solo chiamante di produzione di `markTimeout`, `ExecutionStore.concludeQueued`, passa per `settle`. Alla scadenza amministrativa reale, entrambi i runtime archiviano mentre la lease può essere ancora occupata. |
| `completeExecution_afterAnExecutionTimeout_doesNotOverwriteTheAlreadyConcludedFuture` | Una risposta tardiva non cambia il timeout condiviso | Equivalente al confine di esito · `elapsed_lifetime_expires_despite_a_future_public_timestamp_and_late_answer` prova che l'expiry non viene sovrascritta; il trigger Java è il timeout del record |
| `completeExecution_whileRetryingDoesNotCompleteTheFutureEarly` | Il retry preparato lascia pendente l'esecuzione | Equivalente · `retry_eligible_callback_failure_does_not_notify_the_caller` |

| Caso Java · `ExecutionCompletionHandlerTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `terminalRecordsTheOriginalPathAndTerminalResult` | Conservare il percorso e classificare il risultato terminale | Equivalente al confine metriche · `advanced_and_soak_export_histograms_completion_series_and_profile_gauge` verifica path e outcome esposti |
| `ExecutionCompletionHandlerTest.dispatch_whenExecutionRecordMissing_releasesSlotAndSkipsRouter` | Un dispatch senza record non inizia I/O e non trattiene lo slot | Portato · `dispatch_releases_its_lease_after_the_execution_record_disappears` acquisisce lo slot, rimuove il record con una sweep di scadenza e avvia il task di dispatch. Il socket di loopback resta senza connessioni, il contatore di dispatch non aumenta, lo slot torna acquisibile e lo stesso esito resta archiviato. |
| `dispatch_whenExecutionAlreadyTerminal_releasesSlotAndSkipsRouter` | Un record concluso prima del dispatch impedisce il POST | Equivalente · `callback_before_dispatch_is_warm_and_late_answers_are_ignored` verifica la soppressione del dispatch e i contatori |
| `ExecutionCompletionHandlerTest.dispatch_whenRouterThrowsSynchronously_completesExecutionWithError` | Fallimento nella costruzione del dispatch conclude con errore | Specifico Java per eccezione sincrona del mock. Gli errori restituiti dal trasporto Rust sono provati nella [scheda dispatch](control-plane-dispatch.md) |
| `ExecutionCompletionHandlerTest.dispatch_poolMode_routesToPoolDispatcherAndCompletesSuccess` | EXTERNAL invoca l'endpoint e conclude con successo | Equivalente · M1 `invoke-external-json` |
| `dispatch_deploymentWaitsForWakeUpBeforeRoutingExternally` | Non instradare prima della readiness | Equivalente · `binary_kubernetes_wake_up_fences_later_invocations_until_current_readiness` |
| `dispatch_deploymentWakeUpFailureCompletesWithDistinctErrorWithoutRouting` | Il fallimento del wake impedisce dispatch e ha codice distinto | Equivalente · `binary_kubernetes_fails_the_first_read_without_a_ready_observation` |
| `ExecutionCompletionHandlerTest.completeExecution_withRetry_doesNotCompleteTheFuture` | L'osservatore resta in attesa durante il retry | Equivalente · `retry_eligible_callback_failure_does_not_notify_the_caller` |
| `ExecutionCompletionHandlerTest.completeExecution_afterMaxRetries_completesTheFuture` | Esauriti i retry, il chiamante riceve il fallimento | Equivalente · `default_max_retries_produces_four_attempts_with_preserved_identity` |
| `ExecutionCompletionHandlerTest.completeExecution_withSuccess_completesImmediately` | Il callback di successo consegna il risultato al waiter | Equivalente · `callback_completes_held_caller_and_keeps_capacity_until_drain` |
| `completeExecution_withSuccess_readsFieldsUnderLockWithoutSnapshot` | Leggere i dati della conclusione nella stessa sezione critica senza copiare lo snapshot | Specifico della strumentazione Java. Rust seleziona sotto lock e condivide il risultato con `Arc`; `terminal_status_snapshot_shares_the_retained_answer_allocation` verifica l'allocazione dell'archivio |
| `completeExecution_afterTimeout_doesNotOverwriteTimeoutOrEmitSuccessMetrics` | Il timeout vince sulla risposta tardiva anche nelle metriche | Portato · `administrative_expiry_closes_the_held_transport_and_archives_the_error` avvia il POST, fa scadere l’esecuzione, poi invia due callback di successo. Resta archiviato `EXECUTION_EXPIRED` con un solo errore e zero successi. |
| `ExecutionCompletionHandlerTest.retry_preservesExecutionId` | I tentativi mantengono un unico execution ID | Equivalente · `default_max_retries_produces_four_attempts_with_preserved_identity` |
| `ExecutionCompletionHandlerTest.retry_clearsIdempotencyKey` | Il nuovo tentativo non inoltra di nuovo la chiave del chiamante | Equivalente al confine pubblico · `default_max_retries_produces_four_attempts_with_preserved_identity` verifica la chiave sul solo primo POST. `keyed_retry_replay_does_not_dispatch_a_third_attempt` controlla che il binding resti disponibile per replay |
| `ExecutionCompletionHandlerTest.retryWithQueueFull_completesFutureWithError` | Il rifiuto conserva l'errore originale | Equivalente · `retry_capacity_refusal_preserves_the_failed_callback_answer` |
| `ExecutionCompletionHandlerTest.retryWithQueueFull_afterSuccessfulRetries_completesFuture` | Rifiuto dopo un retry ammesso conclude con l'ultimo errore | Portato · `a_full_queue_refuses_the_second_retry_and_preserves_its_error` lascia arrivare il secondo tentativo al backend, occupa la coda e verifica l’errore archiviato del secondo tentativo. Il controllo a coda libera raggiunge il terzo tentativo. [Retry](control-plane-retry.md) |
| `directCompletionDoesNotReleaseAnotherDispatchLease` | La conclusione non restituisce una risorsa che appartiene a un altro dispatch | Equivalente · `failed_callback_retry_refusal_keeps_original_error_and_physical_lease` osserva la lease fisica ancora posseduta |

| Caso Java · `ExecutionCompletionHandlerTimingTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `perAttemptWait_serviceTime_andTotalDuration_areRecordedSeparatelyAcrossRetries` | Un campione per le tre durate, con origine corretta | Portato al confine Prometheus · `retry_records_original_admission_and_only_the_final_attempt_latency` separa la durata del primo servizio da attesa e servizio finale. La fixture Rust conclude con un errore 503 |
| `aTimeoutRecordsOneTotalConclusion_andNoCensoredServiceEvenOnLateCallbacks` | Il timeout non campiona come rapido un servizio incompleto | Portato · `administrative_expiry_closes_the_held_transport_and_archives_the_error` verifica un solo campione end-to-end da 30 s, zero campioni di servizio e di attesa in coda, anche dopo due callback tardivi. Il trasporto era effettivamente iniziato. |
| `aRetryThatCannotBeScheduled_stillRecordsTheInvocationTotal` | Il rifiuto registra il totale senza un campione di tentativo mai partito | Portato allo scrape · `retry_publication_refusal_is_error_without_start` verifica un campione end-to-end, zero campioni di servizio e attesa, nessuna classificazione cold/warm e un singolo POST. Il 500 del trasporto resta l’esito quando il gateway rifiuta il retry. |
| `theOriginalAdmissionInstantSurvivesRetriesInTheRecord` | Il retry non sostituisce l'istante di ammissione | Equivalente come effetto misurabile · la nuova prova distingue il tempo trascorso prima dell'attesa finale |
| `anOffloadedSuccessRecordsItsEndToEndConclusion` | Il successo remoto ha un campione e2e | Portato · `offload_ready_assignment_crosses_http_once` verifica che l'origine registri esattamente un campione positivo dopo l'esito remoto e che il backend riceva un solo POST |
| `anOffloadedFailureRecordsItsEndToEndConclusion` | Il fallimento remoto ha un campione e2e | Portato · `offload_cloud_dispatch_and_direct_fallback_keep_origin_id` e la variante function-queue interrompono il POST remoto e verificano un 502, un solo invio alla destinazione pianificata e un campione e2e complessivo dopo invocazione e replay. |
| `anInvocationConcludedOutsideTheCompletionHandlerStillRecordsItsTotalOnSettle` | Un timeout in coda registra il totale senza servizio | Equivalente · `queue_expiry_records_terminal_timers_without_active_attempt_timers` |
| `aConclusionAlreadyEmittedElsewhereIsNotEmittedAgainByTheCompletionPath` | Una conclusione già pubblicata non duplica il campione | Portato per esito e metriche · `administrative_expiry_closes_the_held_transport_and_archives_the_error` registra la conclusione dalla sweep mentre il trasporto è attivo. Due callback di completamento successivi mantengono lo stesso archivio e un solo campione end-to-end. Java inietta il guard metriche già consumato. |

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `ExecutionCompletionHandlerRetryMetricsRegressionTest.e2eLatencyAfterARetry_shouldReflectTheOriginalAdmissionTime_notJustTheLastAttempt` | Il timer end-to-end include servizio e attese precedenti al tentativo finale | Portato · `retry_records_original_admission_and_only_the_final_attempt_latency` verifica un solo campione e una differenza almeno pari al servizio iniziale |
| `ExecutionCompletionRetryPublicationTest.theRecordMonitorIsFreeWhileTheNextAttemptIsPublished` | Non trattenere il monitor durante il confine di pubblicazione | Equivalente al punto di ingresso nello scheduler · `retry_published_after_terminal_callback_does_not_leave_a_ticket` e `stale_retry_publication_preserves_the_newer_attempt_ticket` usano il clock dello scheduler per rientrare nel record e modificarlo prima che l’accodamento ritorni. La mutex Rust non è ricorsiva. Java prova l’accesso da un secondo thread con un latch. |
| `ExecutionCompletionRetryPublicationTest.publishingTheNextAttemptIsNotASecondAdmission` | Il retry non conta una nuova ammissione | Equivalente · `queue_enqueue_retry_and_rejection_are_distinct` verifica ammissione, enqueue e retry separati |
| `ExecutionCompletionRetryPublicationTest.aFailedPublicationConcludesTheSameExecutionWithoutRefusingAnAdmission` | Rifiuto di pubblicazione: errore terminale, non rifiuto API | Equivalente al confine osservabile · `retry_publication_refusal_is_error_without_start` verifica l'errore terminale e le metriche della coda |
| `ExecutionCompletionRetryPublicationTest.lateRefusalPreservesOriginalErrorAndDoesNotReenterRetryPolicy` | Il rifiuto tardivo conserva l'errore e non innesca un altro retry | Portato · `queued_retry_publishes_configured_backoff_once_or_preserves_the_original_error` chiude la coda prima di pubblicare. Il waiter riceve il 503 originale. Ripetere il rifiuto o la pubblicazione lascia invariati il tentativo 2, i contatori e l’unico esito archiviato, senza ticket residui. |
| `ExecutionCompletionRetryPublicationTest.refusalMayRunBeforePublicationReturnsTrue` | Un rifiuto sincrono durante la pubblicazione può concludere una sola volta | Specifico della callback iniettata nell'interfaccia Java. Il rifiuto Rust è rappresentato dal ritorno di ammissione o dall'esito del ticket |
| `ExecutionCompletionRetryPublicationTest.throwingPublicationPreservesOriginalFailureAndRetryCount` | Fallimento di pubblicazione non rimpiazza l'errore né altera il conteggio | Equivalente al confine del rifiuto · la prova della coda chiusa verifica il 503 originale, un retry, un rifiuto e nessun ticket pubblicato. Java inietta un’eccezione; la coda Rust restituisce un rifiuto tipizzato. |
| `ExecutionCompletionRetryPublicationTest.configuredBackoffReachesMeteredPublication` | Il backoff effettivo è rispettato e pubblicato una sola volta | Portato · la prova configura un backoff di 4 s e verifica per il tentativo 2 la finestra effettiva di 2–4 s. La pubblicazione aggiunge un solo ticket ritardato, un solo enqueue e nessun nuovo retry, anche ripetendola. |

## Scadenza amministrativa e rilascio del trasporto

La scadenza reale per `maxLifetime` rimuove il record e consegna
`EXECUTION_EXPIRED` mentre la lease può appartenere ancora al trasporto.
L’[oracolo Java](../../../tools/java-oracles/AdministrativeExpiryDrainTest.java)
fa scadere davvero lo store con un clock controllato, mantiene incompiuto
il lavoro locale e poi lo conclude. L’archivio è già visibile al mapper
quando la capacità è ancora occupata. Il risultato tardivo restituisce
la lease e conserva lo stesso esito. Le prove Rust verificano archivio e
budget prima che il socket possa chiudersi, la risposta del waiter, l’EOF
e il rilascio univoco. Archivio e risposta al waiter espongono `error`
con `EXECUTION_EXPIRED` e il messaggio del riferimento Java. I 408 del
chiamante continuano a usare il loro distinto stato `timeout`.

Per il nuovo oracolo, da questo repository con `JAVA_REFERENCE` puntato
a una copia di lavoro temporanea della revisione fissata e con JDK 25:

```sh
oracle=tools/java-oracles/AdministrativeExpiryDrainTest.java
dest="$JAVA_REFERENCE/platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/service/AdministrativeExpiryDrainTest.java"
(
  set -e
  test ! -e "$dest"
  cp "$oracle" "$dest"
  trap 'rm -f -- "$dest"' EXIT
  "$JAVA_REFERENCE/gradlew" -p "$JAVA_REFERENCE" --offline -PjavaVersion=25 \
    :control-plane:test --tests '*AdministrativeExpiryDrainTest'
)
```

## Riproduzione

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*ExecutionCompletionHandler*Test' --tests '*ExecutionCompletionRetryPublicationTest'

cargo test --locked --offline -p nanofaas-control-plane \
  --lib administrative_expiry_keeps_its_answer_after_duplicate_retry_refusals
cargo test --locked --offline -p nanofaas-control-plane --features async-queue,sync-queue \
  --lib queued_retry_publishes_configured_backoff_once_or_preserves_the_original_error
cargo test --locked --offline -p nanofaas-control-plane --features async-queue,sync-queue \
  --lib queue::async_queue_root_review
cargo test --locked --offline -p nanofaas-control-plane --test retry_callback \
  unspecified_attempt_values_use_legacy_completion
cargo test --locked --offline -p nanofaas-control-plane --test m3_function_timers
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload-runtime-preview,forecasting,p2p-discovery \
  --lib offload_ready_assignment_crosses_http_once
```
