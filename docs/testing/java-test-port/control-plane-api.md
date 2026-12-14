# HTTP e OpenAPI del control plane

I casi Java sotto `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/api` vengono confrontati sul metodo, sul path e sulla rappresentazione osservabile. Questa scheda è in lavorazione.

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `ApiErrorResponsesTest.validationDetailsCannotBeChangedAfterPublication` | L'errore pubblicato conserva i dettagli anche se il chiamante modifica il contenitore originale. Le chiavi sono error, message e details | Equivalente per l'ownership e il contratto. `validation_error` prende in proprietà il `Vec<String>` e serializza una struttura. `controller_names_use_java_blank_rules_before_lookup_or_manual_json` asserisce l'intero oggetto JSON. Le eccezioni Java sul tentativo di mutazione della mappa sono specifiche della rappresentazione Java. [Ownership](../../../platform/control-plane/app/src/core/http/api.rs) · [Test HTTP](../../../platform/control-plane/app/tests/http_method_validation_review.rs) |
| `FunctionApplicationPendingHttpMappingTest.unavailableFunctionIsReportedAsConflictWithAnExplicitErrorCode` | Stato 409 e `FUNCTION_APPLICATION_PENDING`, con nome della funzione e causa applicativa nel messaggio | Portato · `pending_application_conflict_names_the_function_and_reason` asserisce 409, codice, nome e causa controllata al confine della risposta. `unavailable_managed_record_survives_unrelated_save_and_cannot_dispatch` prova anche l'endpoint durante un recupero reale. [Test di recupero](../../../platform/control-plane/app/tests/catalog_restart.rs) |
| `OpenApiRouteCoverageTest.everyPublicRouteIsInTheComposedSpec` | Ogni route pubblica dichiarata è documentata. Java scansiona le annotazioni, comprese quelle dei controller condizionali, ed esclude il prefisso interno | Portato per le dichiarazioni Axum riconoscibili · `declared_axum_operations_have_openapi_entries` confronta metodi e path ricavati dal sorgente con l'unione dei frammenti OpenAPI. La fixture verifica nuovi path, nuovi verbi e dichiarazioni non interpretabili. Le prove TCP verificano la composizione e l'esposizione per i profili eseguiti. [Perimetro del controllo](../../architecture/source-rules.md#dichiarazioni-http-e-openapi) |
| `OpenApiRouteCoverageTest.enabledModuleRoutesAreDocumented` | La composizione con build-metadata e runtime-config dichiara e documenta i due GET pubblici | Portato · `enabled_build_metadata_and_runtime_config_routes_are_documented` prova i due GET sullo stesso listener e controlla che entrambi siano dichiarati nel documento servito. [Metadata](../../../platform/control-plane/app/tests/build_metadata.rs) · [Runtime config](../../../platform/control-plane/app/tests/runtime_config.rs) · [Composizione](../../../platform/control-plane/app/tests/m3_openapi_composition.rs) |


## Verifica delle composizioni

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features --test openapi_routes
cargo test --locked --offline -p nanofaas-control-plane --features build-metadata,runtime-config \
  --test openapi_routes --test m3_openapi_composition --test runtime_config --test build_metadata
```

Tre test passati nel core e 26 nella composizione. Il controllo esistente
dell'inventario aspettava l'assenza di runtime-config anche quando la
feature compilava il relativo frammento OpenAPI. La verifica ora distingue
la presenza nello spec compilato dall'attivazione della route a runtime.
La modifica riguarda solo le asserzioni e i test.

## Ammissione HTTP

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `RateLimitWebFilterTest.refusesAnInvokeRequestWithoutCallingTheChain` | Limite zero rifiuta l'invocazione prima della decodifica o del dispatch | Equivalente · `malformed_json_below_the_limit_is_refused_before_parsing_at_zero_rate` rifiuta prima del parsing e `zero_rate_refuses_before_parsing_but_preserves_ingress_bounds_and_other_routes` comprende anche una funzione registrata |
| `RateLimitWebFilterTest.refusesAnEnqueueRequestTheSameWay` | Limite zero vale anche per enqueue | Equivalente · il test di processo `zero_rate_refuses_before_parsing_but_preserves_ingress_bounds_and_other_routes` include l'enqueue |
| `RateLimitWebFilterTest.letsTheRequestThroughWhenUnderTheLimit` | Quota disponibile consente l'invocazione | Equivalente · `default_rate_admits_a_local_invocation` |
| `RateLimitWebFilterTest.ignoresPathsOutsideTheTwoInvocationSuffixesEvenWhenTheLimitIsExhausted` | La quota esaurita non intercetta route fuori invocazione | Equivalente · il test di processo prova registrazione, callback e POST a un path senza suffisso |
| `RateLimitWebFilterTest.ignoresNonPostRequestsToInvocationPathsEvenWhenTheLimitIsExhausted` | GET su path di invocazione prosegue al routing normale | Equivalente · il test di processo asserisce 404 per questo GET a quota zero |
| `RateLimitWebFilterTest.refusesAPercentEncodedInvokePathInsteadOfLettingItBypassTheFilter` | Il rate limit si applica al path risolto dal router | Equivalente · il test di processo include il separatore di invocazione percent-encoded |
| `RateLimitWebFilterTest.setsRetryAfterHeaderOnARefusedRequest` | Il rifiuto 429 segnala Retry-After a un secondo | Equivalente · il test di processo asserisce il valore per tutti i casi rifiutati |
| `IngressBodyLimitHttpTest.declaredContentLengthAboveTheLimitReturns413BeforeControllerParsing` | Content-Length oltre il limite rifiutato prima del controller | Equivalente · `s4_ingress_limit_boundaries_and_connection_reuse` asserisce 413 e assenza di richieste all'upstream |
| `IngressBodyLimitHttpTest.boundedIngressPrecedesRateAndReplayShortcuts` | Body oltre il limite rifiutato prima del rate limiter e anche con header di idempotenza | Portato · `zero_rate_refuses_before_parsing_but_preserves_ingress_bounds_and_other_routes` verifica 413 con chiave e quota zero. `exact_key_capacity_serves_replays_at_saturation` verifica 413 con una chiave che ha già un esito, senza ulteriore dispatch e con replay valido ancora disponibile |
| `IngressBodyLimitHttpTest.chunkedBodyCrossingTheLimitReturns413AndTheConnectionRemainsUsable` | Body chunked oltre soglia rifiutato e richiesta seguente utilizzabile | Equivalente per soglia e riuso · `s4_ingress_limit_boundaries_and_connection_reuse` verifica persino la stessa connessione. Distinguere il body finito del caso Rust dal publisher Java che rimane aperto |
| `IngressBodyLimitHttpTest.bodyExactlyAtTheLimitReachesNormalRouting` | Un body esattamente pari alla soglia raggiunge il router | Equivalente · `s4_ingress_limit_boundaries_and_connection_reuse` asserisce 404 per una funzione assente |
| `IngressBodyLimitHttpTest.repeatedOversizedBodiesLeaveNoIngressStateThatRejectsTheNextBoundedBody` | Rifiuti ripetuti non pregiudicano la successiva richiesta valida | Equivalente · `s4_ingress_limit_boundaries_and_connection_reuse` ripete 32 volte e verifica il routing della richiesta seguente |
| `IngressCodecAlignmentTest.rejectsAnUnsupportedFirstApplicableCustomReaderInsteadOfSelectingALaterReader` | Boot verifica il reader WebFlux effettivamente selezionato | Specifico Java · Rust non seleziona un reader dalla catena WebFlux. Il limite prima della decodifica è provato a livello HTTP |
| `IngressCodecAlignmentTest.rejectsAConfiguredLimitThatDoesNotMatchTheActiveReader` | Il limite di ammissione e quello del codec restano coerenti | Equivalente per il vincolo osservabile · `raising_canonical_ingress_also_raises_the_json_codec_limit`. Il rifiuto di un reader Spring divergente appartiene alla composizione Java |

Riferimenti. [Rate limit](../../../platform/control-plane/app/tests/rate_limit.rs) ·
[Prova rate limit di processo](../../../platform/control-plane/app/tests/rate_inputs_review.rs) ·
[Ingress e capacità](../../../platform/control-plane/app/tests/lifecycle_capacity.rs) ·
[Configurazione ingress](../../../platform/control-plane/app/tests/configuration_inputs_review.rs).


## Budget temporale di esecuzione

| Caso Java · `ExecutionLifetimeBudgetHttpTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `registrationRefusesATimeoutLongerThanTheExecutionLifetime` | Il timeout del singolo tentativo supera la vita massima e viene rifiutato con 400 | Portato · `execution_lifetime_bounds_the_attempt_budget_on_registration_and_patch`. Il caso di confine già presente è `configured_max_lifetime_bounds_registration_attempt_budget` |
| `registrationCountsEveryRetryAttemptAgainstTheExecutionLifetime` | Quattro tentativi da 600 ms vengono rifiutati quando la vita massima è 2 s | Portato · lo stesso test usa i valori Java |
| `registrationAcceptsAttemptsThatFitTheExecutionLifetime` | Quattro tentativi da 400 ms danno registrazione 201 con vita massima di 2 s | Portato · lo stesso test usa il helper `register_ok` |
| `patchRefusesATimeoutThatNoLongerFitsTheExecutionLifetime` | PATCH oltre budget rifiutata. La funzione mantiene timeout e numero di retry | Portato · lo stesso test asserisce 400 e rilegge la funzione via GET |

La suite [lifecycle_capacity](../../../platform/control-plane/app/tests/lifecycle_capacity.rs)
passa 21 test. La prova isolata del 409 nel [modulo HTTP](../../../platform/control-plane/app/src/core/http/api.rs)
passa. Gli adapter esistenti di rate limit e configurazione ingress hanno
passato 19 test.


| Caso Java · `IngressBodyLimitWebFilterTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `crossingBufferCancelsTheServerBodySubscriptionAndReleasesReceivedBuffers` | Input oltre limite non trattiene i buffer e la lettura rimane limitata | Equivalente per il limite di lettura al punto di arresto Rust · `read_limited_body_drains_after_oversize_and_stops_at_the_ceiling`. Rust può drenare entro un tetto configurato per riusare la connessione. Subscription Reactor e contatori Netty sono specifici Java. La prova HTTP con un writer che resta aperto è ancora da classificare |
| `declaredOversizeIsRejectedWithoutSubscribingToTheBody` | Rifiuto immediato oltre il limite di drenaggio o con `Expect: 100-continue`. Negli altri casi il server scarta il corpo dichiarato per al massimo un secondo prima del 413. | `read_limited_body_prechecks_declared_length_without_reading`, `declared_oversize_drains_only_within_the_byte_budget` e `declared_oversize_drains_split_body_before_closing_with_413` verificano i limiti e la lettura TCP fino a EOF. |
| `configuredJsonCodecLimitDrivesThePreParsingDeclaredLengthBoundary` | Il limite configurato guida il rifiuto prima della decodifica | Equivalente al confine HTTP · `configured_ingress_limit_affects_real_invocations`, `canonical_ingress_limit_also_bounds_registration_patch_and_callback` e la prova unit con zero poll. La scelta del codec WebFlux è specifica di Java |

Verifica dell'ordine d'ingress con replay e rate limit. 12 test in
`idempotency` e due in `rate_inputs_review`, tutti passati.

## Errori HTTP e proiezioni della funzione

| Caso Java · `GlobalExceptionHandlerTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `handleFunctionRemovalPending_returnsConflictNamingWhatIsLeft` | 409, codice e risorsa rimasta | Portato al confine della risposta · `provider_mutation_errors_keep_their_public_status_and_code`; i test in [catalog_restart.rs](../../../platform/control-plane/app/tests/catalog_restart.rs) coprono anche il recupero |
| `handleValidationErrors_returnsBadRequest` · `handleWebExchangeBindException_returnsBadRequest` · `handleConstraintViolation_returnsBadRequest` | Status 400, codice di validazione e dettagli riferiti al campo | Equivalente al confine HTTP · `controller_names_use_java_blank_rules_before_lookup_or_manual_json` e `typed_timeout_binding_and_method_constraints_precede_nonempty_json_parsing` asseriscono la forma rilevante. Le classi di eccezione Spring sono specifiche Java |
| `errorBodiesKeepAStableFieldOrder` | Ordine stabile dei campi nel corpo d'errore | Portato · `validation_and_bad_request_errors_keep_their_public_field_order` confronta i byte dei due corpi |
| `handleServerWebInputException_returnsBadRequest` | Body invalido restituisce 400 con BAD_REQUEST | Equivalente · i test in [invocation_method_validation.rs](../../../platform/control-plane/app/tests/invocation_method_validation.rs) verificano lo status e il JSON |
| `handleResponseStatusException_returnsCorrectStatus` · `handleResponseStatusException_codeIsTheStatusName` | Errori del router conservano status e codice simbolico, con fallback HTTP_499 quando manca un nome | Portato al confine pubblico · `routing_errors_match_the_java_json_contract` e `method_not_allowed_lists_supported_methods_for_plain_function_paths` verificano status, codice e messaggio dei 404 e 405. Il 404 di una funzione mancante continua a usare `FUNCTION_NOT_FOUND`. Il costruttore Spring di una eccezione 499 è specifico della suite Java. |
| `handleGenericException_returns500` · `handleImageValidationNotFound_returns422` · `handleImageValidationAuth_returns424` | Diagnostica stabile per errore interno, immagine assente o autorizzazione mancante | Portato al confine di proiezione degli errori del provider · `provider_mutation_errors_keep_their_public_status_and_code`. La prova non avvia un registry esterno |

| Caso Java · `FunctionResponseContractTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `serialization_includesManagedDeploymentMetadata` · `serialization_prefersEffectiveEndpointFromDeploymentMetadata` · `serialization_reportsTheObjectNamesTheBackendCreated` | Risposta gestita con modalità, backend, nomi degli oggetti ed endpoint effettivo | Portato · `managed_metadata_is_consistent_across_register_get_and_list` verifica il JSON della proiezione con metadata già tradotti dal provider |
| `listSerialization_usesConsistentShape` | La lista usa la stessa risposta del GET | Portato · lo stesso test confronta i JSON completi di register, GET del registro e lista, senza eseguire un provider |
| `serialization_includesDegradationReasonWhenPresent` · `serialization_omitsBackendFieldsForLocalMode` · `serialization_omitsDeploymentObjectsWhenNothingWasProvisioned` | Degrado esplicito e assenza di metadati in modalità locale o senza oggetti | Portato · `function_response_distinguishes_degradation_from_local_execution` verifica modalità richieste ed effettive, motivo e omissioni |

## Input grezzo dall'HTTP al dispatch

| Caso Java · `InvocationPayloadPassthroughTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aSyncInvocationReachesTheServiceWithItsPayloadAsJsonText` | I byte del JSON di input e i metadata sopravvivono al controllo HTTP | Equivalente · `s3_body_headers_overwritten_and_every_connection_nomination_stripped` verifica lessema grezzo e metadata su un vero dispatch |
| `scalarPayloadsPassThroughToo` | Stringhe con escape, stringa vuota, esponente e booleano preservano la grafia JSON | Portato · `invoke_preserves_the_wire_spelling_of_json_inputs` confronta il body effettivamente inoltrato |
| `whatWasRefusedBeforeIsRefusedTheSameWay` | Input nullo o assente, JSON malformato, body vuoto e media type errato sono rifiutati prima del servizio | Portato · `method_validation_precedes_manual_json_parse_and_input_checks` verifica le quattro forme malformate e i tre input mancanti o nulli prima della ricerca della funzione. `typed_timeout_conversion_precedes_validation_and_json_parse` copre anche body vuoto e media type errato |
| `anAsyncInvocationLeavesTheCallingThreadOnlyWhenItCarriesAnIdempotencyKey` | L'ammissione senza chiave non attende un claimant e il caso keyed può aspettare senza bloccare l'ingress | Specifico Reactor per l'identità di thread. Rust regola l'attesa con Tokio e il proprietario dell'ammissione; verificare i casi di attesa keyed nella tranche coda e idempotenza |
| `anAsyncInvocationDoesToo` | L'input dell'enqueue arriva al dispatch come JSON grezzo | Portato · `enqueue_preserves_the_raw_input_and_metadata_through_dispatch` prova i percorsi con e senza chiave nel modulo async-queue |


| Caso Java · `RawJsonDeserializerTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `thePayloadIsKeptAsJsonTextAndTheEnvelopeAroundItStillBinds` | Input grezzo conservato e metadata dell'envelope letti | Equivalente · il test sync `s3_body_headers_overwritten_and_every_connection_nomination_stripped` verifica entrambi sul dispatch |
| `numbersKeepTheDigitsTheyWereWrittenWith` | Tutte le cifre, i decimali e gli esponenti attraversano il parsing invariati | Portato · `invoke_preserves_the_wire_spelling_of_json_inputs` include l'intero array numerico Java |
| `aMissingOrNullPayloadIsNullSoValidationRefusesIt` | Input omesso e null rifiutati allo stesso confine | Portato nel caso HTTP di input mancante o nullo in `method_validation_precedes_manual_json_parse_and_input_checks` |
| `shapeCountsAreTheSameWhetherThePayloadIsCopiedOrCutOutOfTheRequest` | Conteggi esatti di nodi, profondità e larghezza per le dieci forme parametrizzate | Portato · `input_shape_limits_match_the_java_token_counts` include tutte le fixture, prova il limite esatto e i rifiuti alla soglia inferiore quando applicabile. Rust misura il singolo lessema grezzo invece delle due forme di allocazione Java |

Riferimenti. [Input shape](../../../platform/control-plane/app/tests/input_shape_review.rs) ·
[Runtime lifecycle e dispatch](../../../platform/control-plane/app/tests/lifecycle_capacity.rs) ·
[Coda asincrona](../../../platform/control-plane/app/tests/m3_async_queue.rs).

## Confine HTTP osservato

Con i server su loopback, `POST /v1/functions/missing` e
`PUT /v1/functions` rispondono 405 con `METHOD_NOT_ALLOWED` e il
messaggio che indica il metodo. Il 404 di routing restituisce
`NOT_FOUND` e il messaggio con il percorso risorsa normalizzato e
l’URI originale, query inclusa. Per
`GET /v1/functions/missing` entrambi i server restituiscono
`FUNCTION_NOT_FOUND`. La prova confronta il JAR Java della revisione
fissata con i test Rust sul registro volatile. Le route amministrative
P2P aggiunte in fase di avvio usano lo stesso formato per il 405.
[Riproduzione dello scostamento iniziale](https://github.com/Nanofaas/nanofaas-rust/issues/1)

Java omette `Allow` nei 405 osservati. Rust lo include per i metodi
rifiutati da Axum e ora anche per `POST /v1/functions/missing`, dove
riporta `GET`, `HEAD`, `PATCH` e `DELETE`. Il controllo locale
`method_not_allowed_lists_supported_methods_for_plain_function_paths`
copre il ramo manuale e il rifiuto automatico sulla collezione.
[Issue Java #364](https://github.com/Nanofaas/nanofaas/issues/364) ·
[RFC 9110 §15.5.6](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.5.6).

Sulla collezione e su un nome senza suffisso, `OPTIONS` restituisce
200 in Java e 405 in Rust. Per il nome senza suffisso l'`Allow`
automatico di Axum include anche `POST`, perché la route gestisce
gli stessi segmenti con `:invoke` e `:enqueue`. `HEAD` su una route
inesistente restituisce 404 e body vuoto in entrambi, con
`Content-Type: application/json`. Con `Accept: text/html`,
Java restituisce 406 per il 404 di routing e per il 405 sulla
collezione. Rust conserva rispettivamente 404 e 405 e usa il formato JSON.

Le tre classi Java FunctionResponseContractTest, GlobalExceptionHandlerTest
e InvocationPayloadPassthroughTest passano complessivamente 23 casi.
Sul lato Rust, la verifica seleziona `api::tests`, `registry::tests`,
`invocation_method_validation`, `input_shape_review`, `lifecycle_capacity`
e `m3_async_queue` con feature async-queue esplicita.

## Validazione della registrazione e dell'invocazione

| Caso Java · `ValidationTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `register_withBlankName_returns400` | Nome blank rifiutato con dettaglio del campo | Equivalente · [function_notblank.rs](../../../platform/control-plane/app/tests/function_notblank.rs) verifica anche gli spazi Unicode secondo il contratto Java |
| `register_withNullImage_returns400` · `register_withZeroConcurrency_returns400` | Immagine nulla e concorrenza zero rifiutate | Equivalente per status e codice · `validation_rejects_malformed_inputs` |
| `register_withNonPositiveResource_returns400` · `register_withResourceRequestAboveLimit_returns400` | Risorsa non positiva o richiesta sopra limite rifiutata, con dettaglio | Portato · `invalid_resources_report_the_field_or_constraint` controlla 400, codice e dettaglio del campo o vincolo con i payload Java. Verifica anche l'assenza di nuove registrazioni |
| `register_withCpuPrecisionAboveMillicores_returns400` · `register_withLegacyResourceFormat_returns400` | Precisione CPU fuori limite e vecchio formato rifiutati | Equivalente · `validation_rejects_malformed_inputs` prova i casi, `review_cpu_precision_is_validated_before_rounding` aggiunge valori più precisi |
| `register_withValidSpec_returns201` | Specifica valida viene registrata | Equivalente · `register_defaults_omissions_and_delete` verifica 201, risposta e stato |
| `invoke_withTimeoutOverrideOutsideTheDocumentedRange_returns400` | Timeout minore di 1 o maggiore di 300.000 rifiutato prima del servizio | Equivalente · `typed_timeout_conversion_precedes_validation_and_json_parse` asserisce soglie, campo e ordine di parsing |
| `invoke_withNullInput_returns400` · `invoke_withValidRequest_callsService` | Input nullo rifiutato, input valido arriva al lookup o al dispatch | Portato per l'input nullo con dettaglio nel nuovo insieme di casi, equivalente per l'input valido · `method_validation_precedes_manual_json_parse_and_input_checks` |
| `validationError_hasCorrectFormat` | La risposta di validazione conserva codice, messaggio e dettagli non vuoti | Equivalente per il formato · `validation_and_bad_request_errors_keep_their_public_field_order` prova la rappresentazione esatta. La composizione di più violazioni viene verificata in `typed_timeout_conversion_precedes_validation_and_json_parse` |

Riferimenti. [Suite del registro](../../../platform/control-plane/app/tests/registry_management.rs) ·
[Validazione dei metodi](../../../platform/control-plane/app/tests/invocation_method_validation.rs).

## Stato e modifica delle repliche

| Caso Java · `FunctionControllerReplicaTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `getReplicas_returnsDesiredAndReadyCounts` | GET 200 con nome e conteggi distinti per repliche desiderate e pronte | Equivalente · `router_invokes_discovered_replica_over_http` ottiene 2 e 1 dal provider simulato e verifica l'intero JSON. Il caso Java usa 5 e 3 |
| `getReplicas_returns404WhenFunctionNotFound` · `setReplicas_returns404WhenFunctionNotFound` | GET e PUT 404 JSON con codice e messaggio della funzione mancante | Portato · `replica_routes_reject_missing_and_external_functions_without_provider_io` verifica entrambi i verbi, content type e body esatto senza accessi al provider o modifiche al catalogo |
| `getReplicas_returns400WhenNotDeploymentMode` · `setReplicas_returns400WhenNotDeploymentMode` | GET e PUT 400 JSON con codice e messaggio quando la funzione non è DEPLOYMENT | Portato · la stessa prova usa una funzione EXTERNAL registrata e verifica entrambi i rifiuti |
| `setReplicas_returns200WithCorrectBody` | PUT di un valore positivo restituisce 200, nome della funzione e nuova scala | Equivalente · `router_invokes_discovered_replica_over_http` verifica il body per 3, il salvataggio e il PUT al provider. Il caso Java usa 5 |
| `setReplicas_allowsZeroReplicas` | PUT accetta esplicitamente zero e lo restituisce nella risposta | Portato · `replica_route_accepts_zero_and_persists_the_requested_count` verifica anche il catalogo e la modifica inviata al provider. Il test Java usa un servizio mock |

Le prove Rust esercitano il router reale e il provider Kubernetes contro
un'API simulata su loopback. `binary_kubernetes_scale_zero_round_trip`
copre uno scenario distinto in cui è l'autoscaler a richiedere lo zero.
[Prove del provider](../../../platform/modules/k8s-deployment-provider/tests/support/managed_lifecycle.rs) ·
[Prove del processo](../../../platform/control-plane/app/tests/catalog_restart.rs).

`ErasedResponseBodyHintsTest.everyRecordAccessorOfAnErasedBodyIsInvocableInANativeImage`
è specifico di GraalVM. Verifica gli hint di reflection dei quattro
record di risposta `FunctionResponse`, `ReplicaResponse`,
`ReplicaStatusResponse` e `InvocationQuotaError`. Rust serializza questi
risultati tramite Serde in fase di esecuzione con codice generato in
compilazione. Le prove HTTP di registrazione, replica e quota sono il
riscontro per la regressione di prodotto. La registrazione degli
accessor Java rimane nella suite originale.

## Controller di registrazione e aggiornamento

| Caso Java · `FunctionControllerTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `lifecycleOperationsLeaveTheEventLoop` | Le cinque operazioni di lifecycle evitano di bloccare il thread HTTP | Portato · `binary_managed_lifecycle_keeps_the_api_responsive_during_provider_io` sospende singolarmente registrazione, modifica, variazione e lettura delle repliche, e rimozione nella fixture Kubernetes TCP. Il binario a thread singolo completa un'invocazione LOCAL sulla stessa porta prima che la fixture rilasci ogni risposta. `cancelled_registration_adopts_capacity_acquired_during_durable_save` esercita separatamente l'avanzamento durante un salvataggio durevole sospeso |
| `list_returnsRegisteredFunctions` | GET 200 elenca le funzioni gestite e locali con i metadati di esecuzione | Portato al confine HTTP · `listeners_open_only_after_managed_reconciliation_finishes` verifica la lista EXTERNAL, LOCAL e DEPLOYMENT dopo il recupero dal catalogo, entrambe le modalità di esecuzione e il backend `k8s` della sola voce gestita. |
| `register_conflict_returns409` | Un nome già registrato restituisce 409 `FUNCTION_ALREADY_EXISTS` | Equivalente · `duplicate_registration_is_atomic_under_concurrency` verifica codice, stato e singolo vincitore su registrazioni HTTP concorrenti |
| `register_successDoesNotDependOnSubsequentRegistryLookup` | Un esito riuscito rende 201 senza una seconda lettura soggetta a modifiche concorrenti | Risposta 201 già coperta da `register_defaults_omissions_and_delete`. L'ispezione di `api::register` conferma che lo stato e il corpo provengono direttamente dal risultato della mutazione. Il conteggio delle letture resta un'asserzione del mock Java |
| `get_missingFunction_returns404` · `delete_missingFunction_returns404` · `delete_existingFunction_returns204` | Status ed errore per nome mancante e 204 per rimozione riuscita | Portato per DELETE mancante e risposta esatta, equivalente per gli altri casi · `register_defaults_omissions_and_delete` verifica anche l'assenza della funzione dalla lista |
| `patchAndDelete_illegalState_return503LikeTheOtherLifecycleCalls` | PATCH e DELETE rifiutati con 503 e messaggio quando il catalogo è indisponibile | Portato per il caso di scrittura indisponibile · `pre_rename_failure_preserves_previous_bytes_and_visible_state` verifica insieme POST, PATCH e DELETE con un guasto reale di scrittura. Il ripristino iniziale Rust avviene prima dell'ascolto HTTP |
| `setReplicas_illegalState_returns503WithMessage` | PUT replica restituisce 503 JSON con motivo di indisponibilità | Portato per il caso di scrittura indisponibile · `router_invokes_discovered_replica_over_http` provoca il guasto prima dell'I/O remoto e verifica status, codice e messaggio diagnostico Rust. Il messaggio Java è fornito dal mock |
| `register_withConcurrencyControl_returnsMetadataResponse` | POST 201 con backend Kubernetes e parametri ADAPTIVE_PER_POD | Portato · `managed_registration_reports_adaptive_profile_and_persists_it` verifica il 201, la creazione del Deployment sulla fixture Kubernetes e gli stessi parametri adattivi nella risposta HTTP e nel catalogo scritto. |
| `register_providerSelectionFailure_returns503WithMessage` | Registrazione gestita segnala provider indisponibile | Portato per containerd configurato. `local_http_registration_does_not_connect_to_configured_containerd` chiude il socket al probe di disponibilità e verifica 503 `SERVICE_UNAVAILABLE`, il messaggio del resolver Java con il nome funzione e l’assenza di una nuova registrazione. Il core Rust privo della funzionalità risponde 501 `PORTING_CAPABILITY_UNAVAILABLE`. |
| `register_invalidScalingBounds_returns400WithMessage` | Massimo di repliche a zero restituisce 400 `BAD_REQUEST` con il vincolo violato | Portato · `experimental_refusals_precede_registration` verifica lo stesso messaggio e la precedenza della validazione |
| `get_existingFunction_returnsFunctionResponse` | GET di una funzione degradata distingue DEPLOYMENT richiesto da EXTERNAL effettivo e riporta il motivo | Portato · `get_retains_degraded_function_metadata_after_catalog_save_and_restart` carica una funzione già degradata nel binario, verifica HTTP 200, modalità, endpoint effettivo e motivo, poi ripete il GET dopo una riscrittura del catalogo e un riavvio. |
| `update_returnsUpdatedFunction` · `update_missingFunction_returns404` | PATCH restituisce la funzione aggiornata oppure 404 `FUNCTION_NOT_FOUND` | Equivalente · `patch_null_preserves_values_and_control_replaces_whole_block` verifica aggiornamento e rilettura. `patch_rejects_immutable_and_invalid_fields_without_partial_mutation` verifica il 404 |
| `update_immutableField_returns400InsteadOfSilentlyIgnoringIt` · `update_invalidConcurrency_returns400` | PATCH invalido rifiutato con 400 | Equivalente · `patch_rejects_immutable_and_invalid_fields_without_partial_mutation` verifica immutabilità e limite di concorrenza oltre all'assenza di modifiche parziali |
| `ownedReplicaControlReturnsConflictForManualScalingAndPatch` | Una finestra one-shot con controllo esclusivo rifiuta modifiche manuali di profilo e scala con 409 `REPLICA_CONTROL_OWNED` | Portato per la scala · `docker_one_shot_epoch_keeps_failed_resize_fenced_for_retry` verifica PUT 409 durante la pubblicazione e il drenaggio e 200 dopo il rilascio. Scostamento riprodotto per PATCH · l’aggiornamento di `maxRetries` risponde 200 e si riflette nel catalogo. [Riproduzione](replica-ownership.md#rifiuti-http-con-piano-one-shot-pubblicato) |

[Prove di registrazione](../../../platform/control-plane/app/tests/registry_management.rs) ·
[PATCH](../../../platform/control-plane/app/tests/catalog_patch_review.rs) ·
[Proiezione del registro](../../../platform/control-plane/app/src/core/catalog/registry.rs) ·
[Concorrenza](../../../platform/control-plane/app/tests/m3_concurrency_control.rs).

## Controller di invocazione · ammissione asincrona, polling e callback

| Caso Java · `InvocationControllerTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `invokeAsync_success_returns202AndDelegatesHeaders` · `invokeAsync_capturesCallerHeadersIntoRequest` | 202 e stato queued. Input, metadati, autorizzazione, trace e chiave raggiungono il dispatch sui canali corretti | Portato · `enqueue_preserves_the_raw_input_and_metadata_through_dispatch` osserva il payload del runtime e verifica che gli header di controllo e hop-by-hop restino fuori dalla mappa degli header del chiamante. Il trace e la chiave viaggiano come header HTTP del dispatch |
| `invokeAsync_quotaRefusalPrecedesGenericQueueMapping` | Distinguere il rifiuto di quota dal 429 generico con `Retry-After`, codice, messaggio e risorsa | Portato per le risorse applicabili · `async_quota_refusal_uses_the_core_quota_body` provoca execution e input tramite ammissioni reali, verifica l'intero errore e controlla che non vi siano waiter. Il mock Java inietta anche waiter, risorsa riservata dal percorso sincrono Rust |
| `invokeAsync_functionNotFound_returns404` · `invokeAsync_whenAsyncQueueUnavailable_returns501` | Rifiutare funzione assente o coda disabilitata | Equivalente · `typed_timeout_binding_and_method_constraints_precede_nonempty_json_parsing` verifica 404 anche con un header timeout invalido. `async_disabled_answers_501_before_admission` verifica 501 e zero ammissioni |
| `getExecution_notFound_returns404` · `getExecution_found_returns200` | Polling restituisce 404 per ID assente oppure 200 con ID e stato queued | Equivalente per l'ID assente in `keyed_async_replays_202_and_gone_410_after_outcome_eviction`. Portato per lo stato queued in `queue_size_one_refuses_a_second_pending_async_admission`, con la prima esecuzione bloccata e il secondo ticket effettivamente in coda |
| `completeExecution_returns204AndCallsService` · `completeExecution_withMalformedDispatchAttemptHeader_usesLegacyCompletionPath` · `completeExecution_withNonPositiveDispatchAttemptHeader_usesLegacyCompletionPath` | Callback senza tentativo valido usa la via legacy e dà 204 | Equivalente · `unspecified_attempt_values_use_legacy_completion` verifica anche che la callback faccia terminare l'esecuzione corrente. Include header assente, malformato, zero, negativo e overflow |
| `completeExecution_withDispatchAttemptHeader_passesAttemptToService` | Il tentativo positivo viene usato come identità della callback | Equivalente · `stale_positive_attempt_does_not_mutate_the_execution` distingue via HTTP un tentativo positivo obsoleto da quello attivo e osserva lo stato risultante |
| `completeExecution_acceptsStructuredJsonObjectOutput` | Callback 204 accetta un oggetto con array annidato | Portato · `callback_output_preserves_raw_number_precision` riusa il payload strutturato Java e verifica che l'invocante lo riceva, oltre alla precisione di un numero grande nello stesso oggetto |
| `invokeSync_outcomeGone_mapsTo410WithExecutionId` · `invokeAsync_outcomeGone_mapsTo410WithExecutionId` | Un replay con esito espulso restituisce 410 e l'ID precedente | Equivalente · `byte_evicted_result_keeps_key_tombstone_and_replay_returns_gone` e `keyed_async_replays_202_and_gone_410_after_outcome_eviction` riproducono l'espulsione effettiva nonostante la chiave ancora presente |
| `invokeSync_keyBudgetExhausted_mapsTo429` · `invokeAsync_keyBudgetExhausted_mapsTo429` | Una chiave nuova a capacità esaurita restituisce 429 | Equivalente per sync in `exact_key_capacity_serves_replays_at_saturation`. Portato per enqueue in `keyed_async_replays_202_and_gone_410_after_outcome_eviction`, che verifica anche il replay della chiave già nota |
| `invokeSync_keyStillClaimedByAnotherRequest_mapsTo409` · `invokeAsync_keyStillClaimedByAnotherRequest_mapsTo409` | Una chiave ancora in ammissione restituisce 409 `IDEMPOTENCY_KEY_IN_USE` | Equivalente per sync e portato per enqueue · `pending_claim_uses_function_deadline_before_reserving_a_result_waiter` prepara un claim effettivo, verifica entrambi gli ingressi con async-queue e controlla che non vengano riservati waiter o esecuzioni aggiuntivi |

[Coda asincrona](../../../platform/control-plane/app/tests/m3_async_queue.rs) ·
[Callback](../../../platform/control-plane/app/tests/retry_callback.rs) ·
[Proprietà dei claim](../../../platform/control-plane/app/tests/support/idempotency_lifecycle_review.rs) ·
[Replay degli esiti](../../../platform/control-plane/app/tests/idempotency_ownership_review.rs).

## Controller di invocazione · sync e offload

| Caso Java · `InvocationControllerTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `platformFailuresUseHttpErrorWithoutFunctionMarker` | Usare lo status di errore 429, 503, 504 o 502 con il relativo codice e `Retry-After`, senza attribuirlo alla funzione | Portato · `callback_selected_status_headers_and_encoding_follow_java_source` porta tutte e quattro le combinazioni Java attraverso le callback e controlla la risposta effettiva del chiamante |
| `terminalExecutionTimeoutKeepsItsExistingHttpContract` | Il timeout terminale già rappresentato nell'envelope risponde 200 e non imposta il marker della funzione | Portato per il timeout terminale già archiviato · `queue_expiry_is_live_429_archived_200_and_get_retains_the_error` verifica il 200, lo stato timeout e l'assenza del marker. Offre anche un controllo per il 429 live della coda |
| `functionDecided408KeepsItsStatusMarker` · `invokeSync_functionDecidedStatusCode_usedAsRealHttpStatus` | Uno status deciso dalla funzione, inclusi 408 e 404, è lo status HTTP reale con marker e metadati associati | Portato · `callback_selected_status_headers_and_encoding_follow_java_source` usa entrambi gli status, verifica output, marker, Location e ID coerente tra header e body |
| `invokeSync_success_returnsExecutionHeaderAndBody` | Una invocazione riuscita restituisce 200, output e identificatore coerente | Equivalente · `s3_body_headers_overwritten_and_every_connection_nomination_stripped` verifica il dispatch HTTP reale, status success e identità del risultato rispetto al runtime. `callback_selected_status_headers_and_encoding_follow_java_source` asserisce anche body e header della risposta 200 |
| `invokeSync_capturesCallerHeadersIntoRequest` · `invokeSync_connectionNominatedHeadersAreStrippedFromCallerHeaders` · `invokeSync_everyConnectionHeaderIsConsultedNotJustTheFirst` · `invokeSync_callerCannotForgeHeadersViaBody` | Catturare gli header del chiamante, rimuovere le nomine hop-by-hop da tutte le righe Connection e ignorare la mappa introdotta nel body | Equivalente · `s3_body_headers_overwritten_and_every_connection_nomination_stripped` controlla due nomine distinte, il controllo dei dati di corpo e gli header HTTP al runtime |
| `invokeSync_syncQueueRejectedFromMono_mapsTo429WithHeaders` · `invokeSync_syncQueueRejectedThrownSynchronously_mapsTo429WithHeaders` | Le due forme del rifiuto sync conservano 429, `Retry-After` e motivo `est_wait` o `depth` | Equivalente per il contratto · `estimated_wait_refusal_uses_the_shared_estimator` e `depth_refusal_uses_live_headers_and_reuses_the_refused_key` provocano i rifiuti reali; eccezione sincrona e pubblicazione Reactor sono due percorsi Java |
| `invokeSync_queueFull_returns429` · `invokeSync_queueFullFromReactiveCoordinator_returns429` | Coda piena restituisce 429 per entrambe le forme dell'errore Java | Equivalente sul confine HTTP · `depth_refusal_uses_live_headers_and_reuses_the_refused_key` riempie la coda sync. Distinguere le due forme di eccezione di Java non serve al coordinatore Rust |
| `invokeSync_quotaRefusalPrecedesGenericQueueMapping` | Execution, input e waiter restituiscono 429 con risorsa, messaggio e `Retry-After` | Equivalente per l'ammissione · `execution_quota_is_exact_under_two_functions_and_rolls_back`, `input_quota_is_exact_globally_and_per_function` e `waiter_quota_is_exact_globally_and_per_function` provocano i limiti reali attraverso il router |
| `invokeSync_functionDecidedEncoding_isExposedOnEnvelopeResponse` · `invokeSync_copiesAllowedHeaderButExcludesContentTypeFromRealResponse` | Mantiene il marker e l'encoding base64, consente Location e preserva il content type della funzione nel JSON | Equivalente · `callback_selected_status_headers_and_encoding_follow_java_source` verifica il body e gli header reali, con `content-type` a chiave minuscola secondo D10 |
| `invokeSync_noStatusCode_defaultsTo200AsToday` | Senza status esplicito, usa 200 e omette i marker di status e encoding | Portato · `callback_completes_held_caller_and_keeps_capacity_until_drain` verifica il 200 e l'assenza di entrambi gli header per una risposta di successo senza status esplicito |
| `invokeSync_outOfRangeStatusCode_treatedAsPlatformDefaultNot200Lie` | Status fuori intervallo rimane nel JSON senza diventare status HTTP o marker | Equivalente · `callback_selected_status_headers_and_encoding_follow_java_source` verifica il fallback 200, la conservazione di Location e dello status originale e l'assenza del marker |
| `invokeSync_offloaded_addsOffloadedHeader` · `invokeSync_offloadFailed_returns502WithTargetHeader` · `invokeSync_offloadGatewayTimeout_returns504` | Offload riuscito conserva la destinazione e l'ID. Guasto remoto e timeout restituiscono 502 e 504 | Equivalente per i contratti di status e destinazione · `eager_offload_reaches_the_remote_function_and_never_relays_an_incoming_hop` prova success, failure e timeout via processo e server remoto finto. Richiede il binario con offload composto e viene ignorato nel core |
| `invokeSync_remoteAdmissionRefusalPreservesReasonWithoutInventingExecution` | Il rifiuto remoto 429 conserva motivo, destinazione e `Retry-After`. La risposta live omette gli ID | Portato al confine HTTP · `remote_native_refusal_keeps_live_and_replay_views_distinct` verifica l’errore semplice al primo chiamante e l’envelope con ID locale al replay. Le prove one-shot verificano anche due waiter live e un solo POST remoto. [Evidenza](offload-dispatch.md#rifiuto-di-ammissione-remoto) |

[Invocazione e quote](../../../platform/control-plane/app/tests/lifecycle_capacity.rs) ·
[Coda sync](../../../platform/control-plane/app/tests/m3_sync_queue.rs) ·
[Offload](../../../platform/control-plane/app/tests/offload_eager_process.rs).

## Osservazione degli arrivi per forecasting

| Caso Java · `ExternalArrivalObservationTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `externalHttpArrivalIsRecordedOnceAndForwardedHopIsExcluded` · `clientRetriesAreNewArrivalsButServiceResubscriptionIsNot` | Due richieste client, anche con lo stesso input, contano separatamente. Una richiesta inoltrata è esclusa | Portato · `forecasting_observes_only_external_valid_ingress_for_the_active_generation` isola la finestra sync e verifica due arrivi da tre richieste. Rust accumula conteggi per generazione senza conservare un ID per arrivo |
| `newGenerationDoesNotReuseOldIdentityAndUnknownFunctionDoesNotCount` · `invalidHttpBodyDoesNotProduceArrival` | Funzione assente o input invalido esclusi. La funzione ricreata parte con una nuova serie | Portato · lo stesso test verifica 404 e 400 nella finestra senza arrivi, poi elimina e ricrea la funzione e controlla che un nuovo arrivo appartenga soltanto alla nuova generazione |
| `retryingServicePublisherDoesNotCreateAnotherHttpArrival` | Una ripetizione interna del servizio non costituisce un nuovo arrivo HTTP | Portato · `forecasting_counts_one_arrival_for_a_retried_http_invocation` invia una sola richiesta al router, osserva due tentativi HTTP reali (503 e 200) e verifica 0,1 arrivi/s nella finestra di 10 s della generazione attiva. Provato con coda sincrona e dispatch diretto |
| `arrivalIdentityDoesNotDrawFromSecureRandomOnTheInvocationPath` | L'osservazione dell'arrivo non introduce UUID casuali sul percorso invocazione | Specifico Java per il mock di `UUID.randomUUID`. `ForecastObservations::record` incrementa direttamente un conteggio a partire da identità, nome e istante già noti. La prova distinta dell'ID dell'esecuzione resta nel lifecycle |
| `asyncHttpArrivalsAreObservedAndForwardedArrivalsExcluded` | Enqueue osserva l'arrivo originale ed esclude quello inoltrato | Portato · la finestra enqueue verifica un arrivo su due richieste. La composizione forecasting con async-queue verifica anche entrambi i 202. Nel core senza coda la risposta è 501 |

[Test del router](../../../platform/control-plane/app/src/core/http/api.rs) ·
[Serie forecasting](../../../platform/modules/forecasting/src/forecast_observations.rs) ·
[Retry](../../../platform/control-plane/app/tests/retry_scheduling.rs).
