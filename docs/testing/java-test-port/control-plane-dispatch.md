# Dispatch del control plane

La baseline Java comprende 51 metodi e 59 invocazioni in otto classi.
Le fixture M1 sono in [core-external.json](../../../tests/contracts/core-external.json)
e sono eseguite da `external_contract::m1_fixture_cases_pass`.
I test Rust citati senza prefisso si trovano nei test del control plane
o nei loro moduli di supporto.

| Caso Java · `DirectManagedDispatchTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `resolvedEndpointReusesEnvelopeAndHeadersWithoutChangingTheSpec` | Usare la destinazione scelta dal provider senza modificare la specifica e preservando envelope e header | Portato al confine del prodotto · `managed_retry_dispatches_original_envelope_without_mutating_the_catalog` invia il tentativo originale e il retry alla replica scoperta. Body, ID dell’esecuzione e trace ID coincidono. La chiave di idempotenza compare al primo invio. La risposta marcata 201 conserva l’esito di cold start nell’archivio. |
| `providerEvidenceWinsOverUntrustedResponseHeaders` | Attribuire l’esecuzione usando l’evidenza del provider e trattenere l’indicazione di retry | Portato al confine HTTP · `terminal_cloud_errors_require_correlated_execution_evidence_on_replay` confronta due risposte 503 non marcate con header di esecuzione applicativi identici. Solo la ricevuta fisica valida attribuisce il nodo. Entrambe conservano `Retry-After: 2` nella risposta e al replay, con un solo POST al runtime. [Prova offload](offload-dispatch.md#errori-da-una-replica-gestita) |
| `synchronousTransportSetupFailureClosesUnsentReservation` | Restituire la prenotazione non consumata se il trasporto non parte | Portato al confine del trasporto · Java inietta un URI invalido. `managed_connection_refusal_returns_unsent_one_shot_replica` interrompe la connessione TCP verso l’URL valido generato da Docker. Il 502 lascia libera la replica senza ricevuta. Riaperto lo stesso endpoint, una nuova esecuzione invia un solo POST. |
| `timeoutDuringBodyAndCallerCancellationCloseExactlyOnce` | Timeout del corpo e cancellazione liberano la singola prenotazione una sola volta | Portato al confine del dispatch · `managed_body_timeout_and_dispatch_cancellation_release_one_replica_lease` trattiene il body dopo gli header, poi fa scadere o cancella la future del dispatch. In ciascun caso il runtime vede un POST e una chiusura, e torna acquisibile un solo slot. [Issue Java #360](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/360) |
| `theReplicaIsReleasedBeforeTheResultReachesTheRestOfTheControlPlane` | Il consumatore dell'esito vede la replica già libera | Portato per Docker ordinario · `ordinary_docker_releases_the_replica_before_returning_the_result` verifica che l’unico posto sia occupato mentre la risposta è sospesa e riacquisibile dal task che riceve l’esito HTTP, sia per un 200 sia per un 500 del runtime. I retry sono disabilitati. |
| `aReplicaThatNeverFreedUpIsTheSame503AsNoReplicaAtAll` | Esaurimento e assenza di replica restituiscono lo stesso 503 | Equivalente al confine HTTP · `docker_one_shot_accepted_waiter_expires_after_resume_without_dispatching` verifica 503 `RUNTIME_HANDLER_SATURATED` allo scadere dell’attesa di rilascio, senza invii del chiamante scaduto. `managed_dispatch_does_not_fall_back_to_an_explicit_endpoint` verifica lo stesso stato e codice in assenza di repliche. |
| `aReplicaThatStopsBeingAdmissibleBeforeTheSendIsTheSame503` | Revoca prima dell'invio restituisce 503 senza POST | Equivalente · `withdrawn_endpoint_rejects_reserved_invocation_after_http_pool_wait` forza la revoca dopo la prenotazione |
| `anAnswerReceivedInTimeIsNotLostToTheExecutionCheck` | La risposta tempestiva sopravvive al successivo controllo | Portato · `managed_error_answer_survives_evidence_after_the_http_deadline` raccoglie il 500 del runtime prima del termine HTTP e trattiene la ricevuta oltre quel termine. Restano 502, `EXTERNAL_ERROR`, corpo di errore originale e attribuzione valida. [Issue Java #359](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/359) |

| Caso Java · `ExternalDispatcherTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `runtimeFailuresRetainStatusCodeAndRetryHint` | Errori 429/503 del runtime mantengono stato, errore e hint | Equivalente · M1 `invoke-external-429-runtime` e `invoke-external-503-runtime`; `error_bodies_decode_charset_before_runtime_error_extraction_and_keep_retry_headers` |
| `externalTimeoutUsesGatewayTimeoutStatus` | Un timeout esterno torna come 504 | Equivalente · M1 `invoke-external-timeout` |
| `markedBodyIsSubscribedExactlyOnce` | Il body marcato viene consumato una sola volta | Specifico Java · la sottoscrizione è un dettaglio Reactor. Le prove HTTP marcate controllano l'output e contano un solo POST, senza misurare il numero di letture interne |
| `markedTextPlainUsesJsonOutputTypes` | Con marker anche text/plain restituisce tipi JSON | Portato · `marked_reply_uses_json_values_regardless_of_media_type` |
| `malformedMarkedTextPlainIsATransportError` | Un testo marcato con JSON invalido è errore di trasporto | Portato · `marked_malformed_text_or_json_is_a_transport_decode_error` |
| `retryAfterDatesAndDuplicatesAreUnambiguous` | Accettare secondi e date, rifiutare ambiguità, gestire overflow | Portato · `retry_after_accepts_http_dates_and_rejects_ambiguous_values`. Rust traduce una data passata all'istante monotono di ricezione, lasciando intatto il backoff |
| `retryAfterAcceptsLegacyHttpDates` | Accettare RFC 850 e asctime oltre a IMF-fixdate | Portato · stessa tabella del parser |
| `retryHintOnlyBelongsToUnmarkedRateLimitAndUnavailableResponses` | Limitare l’hint ai 429/503 privi di marker | Portato · `retry_hint_is_only_set_for_unmarked_429_and_503` verifica i cinque casi sul dispatch reale e controlla la deadline monotona anche con data HTTP. `marked_function_status_responses_are_never_retried` verifica che l’API conservi l’header applicativo e invii un solo POST per risultato marcato. |
| `retryHintSurvivesErrorBodyDecodeFailure` | Mantenere hint e cold start se la lettura del corpo errore fallisce | Portato e corretto · il [caso del limite di lettura](#limite-del-body-di-una-risposta-di-errore) usa il 429, il limite di 1024 byte e il body da 300.000 byte della baseline Java. |
| `connectionRefusalHasNoRetryHint` | Un errore di connessione non contiene un hint | Equivalente al confine pubblico · `s5_transport_failures_and_deadlines_release_ownership` osserva 502 `EXTERNAL_ERROR`, assenza di `Retry-After` e quote rilasciate su una porta locale chiusa. |
| `sdkRuntimeFailuresWithoutEnvelopeMarkerRemainDispatchFailures` | Errori SDK senza marker rimangono errori del dispatch | Equivalente · M1 `invoke-external-429-runtime` e `invoke-external-503-runtime` |
| `endpointHeadersCannotAttachExecutionEvidenceWithoutAProviderReservation` | Un endpoint ordinario non può attribuire l'esecuzione | Portato al confine HTTP · `marked_reply_uses_json_values_regardless_of_media_type` verifica che l’header applicativo non attribuisca il nodo, anche con risposta marcata. La prova di callback e quella di replay ordinario esercitano gli altri ingressi dell’envelope. |
| `poolDispatchCallsEndpoint` | Chiamare il percorso dell'endpoint configurato | Equivalente · `url_path_query_host_and_embedded_basic_credentials_are_preserved` |
| `poolDispatchSendsDispatchAttemptHeader` | Inviare l'header di tentativo al backend | Equivalente · `default_max_retries_produces_four_attempts_with_preserved_identity` |
| `poolDispatchHandlesTextPlain` | Decodificare testo semplice | Equivalente · M1 `invoke-external-text` |
| `poolDispatchHandlesEmptySuccessfulResponse` | Una risposta di successo vuota ha output nullo | Portato · `empty_unmarked_upstream_success_has_no_output_or_encoding` verifica il 204 upstream e l’esito di successo senza output. |
| `dispatch_functionStatusMarkerPresent_treatsNon2xxAsSuccess` | Uno stato funzione marcato non diventa errore di piattaforma | Equivalente · M1 `invoke-external-marked-status` |
| `dispatch_functionStatusMarkerPresent_propagatesAllowedHeaders` | Propagare solo gli header consentiti | Portato · `marked_reply_uses_json_values_regardless_of_media_type`. I nomi nel JSON seguono la normalizzazione approvata |
| `dispatch_functionStatusMarkerPresent_unrecognizedContentTypeWithJsonBody_survivesIntact` | Con marker decodificare JSON per media type sconosciuto | Portato · `marked_reply_uses_json_values_regardless_of_media_type` |
| `dispatch_functionStatusMarkerPresent_unrecognizedContentTypeWithEmptyBody_yieldsNullOutput` | Con marker e corpo vuoto restituire output nullo | Portato · `marked_reply_uses_json_values_regardless_of_media_type` |
| `dispatch_noFunctionStatusMarker_unrecognizedContentTypePassesTheBytesThroughAsBase64` | Senza marker preservare come base64 i byte di un media type sconosciuto | Portato · `unmarked_unknown_content_type_preserves_bytes_and_media_type` verifica i byte PNG originali dopo decodifica e conserva `image/png`. |
| `dispatch_noFunctionStatusMarker_bodyWithoutContentTypePassesThroughAsBase64` | Senza Content-Type il corpo è base64 | Equivalente · `unmarked_absent_content_type_is_base64` |
| `dispatch_noFunctionStatusMarker_non2xxIsStillExternalError` | Senza marker il 500 è errore esterno | Equivalente · M1 `invoke-external-500` |
| `dispatch_functionStatusMarkerWithTextPlain_decodesBodyAsString` | Una stringa JSON marcata viene decodificata anche con text/plain | Equivalente · M1 `invoke-external-marked-text` |
| `dispatch_functionStatusMarkerPresent_encodingSurvivesTheHop` | Propagare l'encoding della funzione | Portato · `marked_reply_uses_json_values_regardless_of_media_type` verifica header e JSON |
| `dispatch_functionStatusMarkerPresent_noEncodingHeaderYieldsNullEncoding` | Un encoding omesso non acquisisce un valore | Portato · `json_scalars_remain_values_without_an_encoding_header` verifica campo nullo e assenza dell’header HTTP anche con il marker attivo. |
| `dispatch_functionStatusMarkerPresent_malformedBodyIsExternalErrorNotSilentNull` | Un JSON malformato marcato produce errore esplicito | Portato · `marked_malformed_text_or_json_is_a_transport_decode_error` |
| `dispatch_functionStatusMarkerWithOutOfRangeStatus_isPlatformErrorNotPassthrough` | Uno stato marcato fuori intervallo è errore di piattaforma | Equivalente · M1 `invoke-external-marked-out-of-range` |

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `DispatchPoolSaturationTest.aFullPendingQueueIsA503NotAnUpstreamError` | Una coda trasporto esaurita rifiuta con 503 prima dell'invio | Equivalente · `pool_pending_limit_refuses_third_without_another_upstream_request` |
| `ExternalDispatcherColdStartTest.dispatch_extractsColdStartHeaders` | Estrarre cold start e durata di init | Equivalente · `archived_init_duration_follows_java_completion_and_outcome_sentinel` esercita risposta e archivio |
| `ExternalDispatcherColdStartTest.dispatch_warmStart_noColdStartHeaders` | Una risposta warm non archivia un cold start | Equivalente · `warm_answer_ignores_an_init_duration_header` |
| `ExternalDispatcherTimeoutTest.dispatch_nettyTimeoutBeforeOuterTimer_returnsTimeout` | Timeout del trasporto, prima del timer esterno, su header o body 200/500 | Portato al confine HTTP · `timeout_retires_connections_stalled_before_headers_or_during_body` riproduce le tre varianti e verifica 504, `EXTERNAL_TIMEOUT` e la durata configurata. La competizione tra Netty e Reactor appartiene alla suite Java. |
| `ExternalDispatcherTimeoutTest.dispatch_connectionRefused_remainsExternalError` | Connessione rifiutata resta EXTERNAL_ERROR | Equivalente · `s5_transport_failures_and_deadlines_release_ownership` verifica il codice e distingue l’errore di connessione dal 504. |
| `ExternalDispatcherTimeoutTest.dispatch_slowServer_returnsPoolTimeout` | Body lento fallisce entro il timeout della funzione | Portato · `timeout_retires_connections_stalled_before_headers_or_during_body` invia gli header HTTP 200 e trattiene il corpo fino alla chiusura del socket da parte di Rust. L’invocazione termina con 504 e restituisce le quote. |
| `ExternalDispatcherTimeoutTest.dispatch_missingEndpoint_returnsPoolEndpointMissing` | Endpoint mancante produce un errore dedicato | Equivalente · M1 `invoke-external-missing-endpoint` |
| `ExternalDispatcherTimeoutTest.dispatch_serverError_returnsPoolError` | Il 500 non marcato diventa errore esterno | Equivalente · M1 `invoke-external-500` e `s5_transport_failures_and_deadlines_release_ownership` verificano l’errore esterno. Il test di lifecycle verifica anche il rilascio delle quote. |
| `LocalDispatcherLoggingTest.dispatcherLogsOwnIdentityAndRestoresCallerContext` | Correlare il dispatch LOCAL a esecuzione, trace e funzione | Portato al confine del binario · `local_dispatch_logs_use_the_current_invocation_context` invoca due volte la funzione LOCAL nello stesso processo. Il log `dispatch-local` riporta l’ID di ogni esecuzione, funzione e tentativo. Solo la prima invocazione ha un trace e nessun record include il payload. Il contesto Rust è esplicito, senza MDC. |
| `ManagedDispatcherRouterTest.supportedButEmptyNeverFallsBackToAnExternalEndpoint` | Una funzione gestita senza replica non usa l'endpoint esterno di riserva | Portato · `managed_dispatch_does_not_fall_back_to_an_explicit_endpoint` verifica che il dispatch veda un URL esplicito e, senza repliche ammissibili, restituisca 503 `RUNTIME_HANDLER_SATURATED` con zero richieste all’endpoint. |
| `ManagedDispatcherRouterTest.unsupportedServiceAndExternalEndpointsKeepTheirExistingTransport` | Il dispatcher Java mantiene il trasporto HTTP con esito `UNSUPPORTED` per DEPLOYMENT ed EXTERNAL | Portato per EXTERNAL · `managed_dispatch_does_not_fall_back_to_an_explicit_endpoint` verifica che il dispatch gestito eviti l'endpoint alternativo. Per DEPLOYMENT senza provider entrambi i core rifiutano la registrazione con 503 secondo il [contratto aggiornato](../contract-decisions.md#registrazione-senza-provider-dopo-java-387). |
| `RawPayloadDispatchTest.aStructuredResultIsKeptAsTheBytesTheFunctionSent` | Preservare spazi, ordine, decimali e UTF-8 nell'output JSON | Portato · `structured_upstream_json_keeps_its_wire_spelling` confronta il testo raw dell'output con e senza marker |
| `RawPayloadDispatchTest.aStructuredResultThatIsNotValidJsonIsStillAPlatformError` | Rifiutare JSON troncato, input aggiunto o strutture invalide | Portato · `invalid_structured_upstream_json_is_an_external_error` con set Java e i due stati del marker |
| `RawPayloadDispatchTest.scalarResultsAreStillPlainValues` | Tenere i tipi scalari JSON nella risposta | Portato · `json_scalars_remain_values_without_an_encoding_header` riproduce stringa, numero e null senza marker e il booleano con marker. |
| `RawPayloadDispatchTest.theRuntimeReceivesThePayloadTextInsideTheUsualEnvelope` | Consegnare input raw, metadata e header nell’envelope del runtime | Equivalente al confine HTTP · `s3_body_headers_overwritten_and_every_connection_nomination_stripped` verifica nello stesso POST input raw, metadati e header inoltrati secondo la policy di ingresso. `invoke_preserves_the_wire_spelling_of_json_inputs` estende la prova a UTF-8 e numeri. Rust confronta i valori delle mappe e i byte dell’input. |

## Cancellazione del dispatch gestito

La prova Rust esegue il dispatch ordinario Kubernetes e trattiene
il corpo di una risposta 200 dopo gli header su loopback. In una
variante attende `504 EXTERNAL_TIMEOUT`, nell’altra lascia cadere
la future del dispatch. La replica resta occupata finché il
tentativo è attivo. Dopo ciascuna variante viene acquisito un solo
lease e il runtime osserva una chiusura TCP, anche quando il peer
chiude con reset. La disconnessione del client dall’API ha un
contratto separato, con ritiro del waiter ed esecuzione già ammessa
ancora attiva.

Il riferimento Java fallisce in isolamento prima che il server
osservi il POST, mentre la classe completa passa.
[Issue Java #360](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/360)

```sh
cargo test --locked --offline --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue -p nanofaas-control-plane \
  --lib managed_body_timeout_and_dispatch_cancellation_release_one_replica_lease
```

## Correlazione nel logging del dispatch LOCAL

Il riferimento Java passa. La prova binaria Rust registra una funzione
LOCAL e la invoca due volte nello stesso processo. I due eventi JSON
`dispatch-local` riportano i rispettivi `executionId` restituiti
dall’API, lo stesso `functionName` e il numero di tentativo. Il
`traceId` compare solo nella prima invocazione, che lo invia nell’header.
La prova verifica anche che il payload non compaia nei log.
[Design di osservabilità](../../superpowers/specs/2026-12-01-rust-port-design.md#configurazione-e-osservabilità)

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --test local_dispatch local_dispatch_logs_use_the_current_invocation_context
```

## Retry verso la replica scoperta

La fixture registra DEPLOYMENT con un URL alternativo. La
registrazione Kubernetes salva la specifica con endpoint nullo. Il
dispatch ottiene la destinazione dalla lease della replica scoperta.
Il test confronta il catalogo byte per byte e la vista della funzione
prima e dopo l’invocazione. L’URL alternativo non riceve richieste.

Java costruisce a mano un tentativo 2 che conserva la chiave di
idempotenza. La prova Rust attraversa lo scheduler e verifica la
regola dei retry reali, con la chiave sul tentativo 1 e assente
sul 2. Entrambi i POST mantengono lo stesso ID, trace ID, input
grezzo, metadati e header applicativo. L’archivio conferma il cold
start del risultato marcato 201. [Contratto dei retry](../contract-decisions.md)

```sh
cargo test --locked --offline --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue -p nanofaas-control-plane \
  --lib managed_retry_dispatches_original_envelope_without_mutating_the_catalog
```

## Ricevuta della replica dopo il termine HTTP

Il backend Docker è simulato su socket Unix. Il runtime su loopback
trattiene sia l’HTTP 500 sia la ricevuta della replica. Il test aspetta
che l’osservatore di rilascio entri nella barriera della ricevuta,
sblocca il 500 e aspetta lì anche la richiesta di conferma del
dispatch. Solo dopo il termine HTTP si rende disponibile la ricevuta
correlata. Il chiamante ha il proprio budget di attesa e riceve
`502 EXTERNAL_ERROR`, il messaggio del backend e l’attribuzione del
nodo. Il provider osserva un solo POST al runtime.

Il test Java isolato ha restituito 504 in due esecuzioni. L’intera
classe ha passato le otto prove. Il risultato dipende dalla sequenza
di esecuzione osservata e riguarda la riproducibilità del test.
[Issue Java #359](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/359)

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue -p nanofaas-control-plane \
  --lib managed_error_answer_survives_evidence_after_the_http_deadline
```

## Timeout del trasporto HTTP

Il backend di prova legge la richiesta per intero. Per la variante
senza header non scrive alcun byte. Per le varianti con stato 200 e 500
scrive gli header completi con un body dichiarato e mai inviato. In
tutti e tre i casi Rust termina con 504 dopo il timeout della funzione,
chiude il socket visto dal backend e rilascia la capacità di invocazione
e le connessioni attive del pool. Il client ha un budget di attesa più
lungo e i retry della funzione sono disabilitati.

```sh
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --test http_pool_lifecycle --test http_pool_transport
./gradlew --offline -PjavaVersion=25 -PcontrolPlaneModules=all :control-plane:test \
  --tests '*ExternalDispatcherTimeoutTest'
```

## Dispatch gestito senza repliche

Il test Rust inserisce nel registry in memoria una funzione DEPLOYMENT
con URL esplicito e la generazione di capacità corrispondente. Il
provider Kubernetes è configurato su loopback e non ha repliche per
quella funzione. L’invocazione usa il router del prodotto. Il test
registra poi EXTERNAL via API sullo stesso endpoint e osserva una
sola richiesta riuscita. Il caso con URL di riserva verifica il
dispatch a partire dalla voce già pubblicata nel registry.

```sh
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --features k8s-deployment-provider,autoscaler,sync-queue --lib managed_dispatch_does_not_fall_back
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --test external_contract m1_fixture_cases_pass
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --test lifecycle_capacity -- s3_body_headers_overwritten_and_every_connection_nomination_stripped \
  invoke_preserves_the_wire_spelling_of_json_inputs
```

## Limite del body di una risposta di errore

Su un 429 con body da 300.000 byte e limite di 1024 byte, Java conserva
`Retry-After: 1`, il cold start e i 27 ms di inizializzazione. Prima
della correzione Rust rispondeva 502 e perdeva questi metadati. Ora
mantiene il 429 e `Retry-After` nella risposta di invocazione e espone
cold start e durata su `GET /v1/executions/{id}`.

La prova del 503 chunked osserva un solo dispatch quando il retry cade
fuori dalla durata massima. Il pool riceve comunque l’errore di lettura,
chiude la connessione e restituisce le quote. Il 200 e il 429 marcato
con body oltre limite continuano a concludersi con 502.

```sh
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --test lifecycle_capacity oversized_
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --test response_whitespace_review
```

## Baseline locale Java

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests 'it.unimib.datai.nanofaas.controlplane.dispatch.*' \
  --tests '*ReactiveInvocationCoordinatorOffloadTest'
```

Le 14 invocazioni di `ReactiveInvocationCoordinatorOffloadTest` sono
la baseline complementare per l’attribuzione. La [issue #3](https://github.com/Nanofaas/nanofaas-control-plane-rust/issues/3)
conserva il riproduttore della perdita sul primo 200 e sul replay
della revisione iniziale Rust. Nella worktree del porting
`offload_ready_assignment_crosses_http_once` verifica già la
distinzione fra risposte con e senza attribuzione verificata.
`offload_managed_errors_preserve_physical_attribution_on_buyer_replay`
verifica la stessa distinzione sugli errori terminali.
