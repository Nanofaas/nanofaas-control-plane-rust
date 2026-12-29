# Modello, protocollo e policy HTTP

Le classi Java di riferimento di questa scheda sono in
`platform/libs/common/src/test/java/it/unimib/datai/nanofaas/common`.
Le prove di policy nel control plane Rust riguardano il percorso del
server e non richiedono modifiche agli SDK.

## Header e status funzione

| Caso Java · `runtime/ResponseHeaderPolicyTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `filterAllowedHeaders_foldsCaseIndependentlyOfTheDefaultLocale` | Un nome ASCII maiuscolo resta riconosciuto dall'allowlist indipendentemente dal locale | Portato · `response_header_policy_filters_and_keeps_first_case_insensitive_value` prova `CONTENT-DISPOSITION` al confine della policy, con normalizzazione ASCII e indipendenza dal locale |
| `isStatusCodeValid_rangeBoundaries` | Gli estremi inclusi sono 200 e 599. 199, 600 e 999 sono invalidi | Portato · `function_status_accepts_only_the_inclusive_200_to_599_range` controlla gli stessi estremi e il marker per lo status funzione |
| `filterAllowedHeaders_keepsAllowedDropsEverythingElse` | Conserva Content-Type e Location e scarta header estranei o riservati | Portato · `response_header_policy_filters_and_keeps_first_case_insensitive_value` confronta l'intera mappa filtrata |
| `filterAllowedHeaders_isCaseInsensitiveOnKeys` | L'allowlist accetta una grafia minuscola, con valore invariato | Equivalente · il filtro usa nomi HTTP normalizzati, `allowed_response_headers_keep_the_first_latin1_value` asserisce che conserva `etag` e il valore |
| `filterAllowedHeaders_nullInputReturnsEmptyMap` | Input nullo al filtro significa nessun header | Portato per l'equivalente Rust, `HeaderMap` vuota nel test della policy. Il filtro del server Rust non accetta un argomento nullo |
| `filterAllowedHeaders_dedupesCaseInsensitivelyKeepingFirstOccurrence` | Un nome con due grafie diverse produce una sola chiave, con il primo valore | Portato · `response_header_policy_filters_and_keeps_first_case_insensitive_value` inserisce le due grafie, asserisce una sola chiave e il primo valore |
| `filterAllowedHeaders_preservesOriginalCasingOfSurvivors` | Il valore resta invariato e Java conserva la grafia del nome | Deviazione approvata D10 · Rust normalizza il nome nel JSON, mantiene il valore. La prova callback confronta `location` e `content-type` nel JSON |

Riferimenti. [Filtro nel control plane](../../../platform/control-plane/core/execution-runtime/src/invocation/invocation.rs) ·
[Prove callback](../../../platform/control-plane/app/tests/retry_callback.rs) ·
[Registro delle decisioni](../../ROADMAP.md#registro-decisioni).

## JSON grezzo

| Caso Java · `model/RawJsonTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `anyMapperWritesItsTextVerbatimInsideAnEnvelope` | La serializzazione nell'envelope conserva spazi, token numerici e UTF-8 | Portato · la copertura HTTP esistente in [retry_scheduling.rs](../../../platform/control-plane/app/tests/retry_scheduling.rs) confronta il lessema al dispatch. La nuova prova `upstream_body_preserves_raw_json_in_small_and_large_envelopes` usa il corpo piccolo esatto del test Java |
| `aTextLargerThanTheGeneratorBufferAndACharBasedWriterAreWrittenVerbatimToo` | Anche un testo grande arriva invariato sul wire | Portato · lo stesso test replica la stringa grande nel serializer Rust di produzione. Il doppio percorso writer di Jackson è specifico Java |
| `equalityIsByContent` | Uguaglianza e hash di due wrapper Java con gli stessi byte | Specifico Java · Rust usa un valore grezzo Serde al confine del serializer. Audit delle chiavi d'idempotenza e del confronto dei payload a livello di contratto nei test del control plane |


La proposta DeepSeek sulla policy è stata verificata sulle firme e
integrata con le grafie e i valori del caso Java. Rimane distinto il
test già esistente che controlla il primo valore Latin-1 effettivo.

## Logging

| Caso Java · `logging/LogSanitizerTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `escapesEveryLineSeparatorThatCouldForgeAnotherLogEntry` | Un campo con separatori di riga rimane un solo evento di log | Portato al confine del binario · `function_patch_logs_only_the_applied_update_as_one_record` usa CR, LF, NEL, U+2028 e U+2029 in un nome reale. Il PATCH applicato produce una riga di testo o JSON, il duplicato e il rifiuto restano silenziosi. `binary_docker_replica_target_logs_only_accepted_requests` verifica il PUT di replica con U+2028, target uguale accettato e richiesta negativa rifiutata. I messaggi usano gli stessi escape di Java. |
| `returnsAnAlreadySafeStringWithoutAllocatingACopy` | La stringa sicura conserva la stessa istanza | Portato al confine dell’encoder · `console_log_keeps_each_format_to_one_line` verifica che la sanitizzazione di una stringa già sicura restituisca `Cow::Borrowed`. |

## Envelope di invocazione e record pubblici

Il client Rust del control plane legge e scrive i campi necessari
ai confini del suo protocollo. Le prove distinguono il body scritto
sul wire dalle implementazioni interne dei record Java e degli SDK.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `CommonModelTest.invocationResult_success_hasOutput` | Un callback riuscito conserva output e assenza di errore | Equivalente al server · `callback_completes_held_caller_and_keeps_capacity_until_drain` consegna il risultato al waiter. |
| `CommonModelTest.invocationResult_error_hasErrorInfo` | Un callback fallito consegna il codice e il messaggio | Equivalente al server · `retry_capacity_refusal_preserves_the_failed_callback_answer` e la prova wire di ErrorInfo. |
| `CommonModelTest.invocationResult_success_hasNullEnvelopeFieldsByDefault` | L’assenza di estensioni mantiene valido il risultato base | Equivalente al decoder · `unspecified_attempt_values_use_legacy_completion` usa il corpo senza estensioni. Il costruttore dell’SDK Java resta Java. |
| `CommonModelTest.invocationResult_successWithEnvelope_carriesFields` | Il callback conserva status, header ammessi e encoding | Equivalente con D10 · `callback_selected_status_headers_and_encoding_follow_java_source` verifica il risultato, con nomi HTTP normalizzati. |
| `CommonModelTest.invocationResult_jsonRoundTrip` | Il callback JSON conserva i campi dell’envelope | Equivalente al percorso HTTP di ingestione e risposta · la stessa prova verifica i campi effettivamente inoltrati. |
| `CommonModelTest.invocationResult_deserializesLegacyCallbackBody` | L’assenza dei campi aggiunti non invalida il callback storico | Equivalente · `unspecified_attempt_values_use_legacy_completion`. |
| `CommonModelTest.errorInfo_recordAccessors` | Codice e messaggio mantengono le chiavi attese nel risultato | Portato al wire · `invocation_and_execution_envelopes_keep_exact_keys_and_nullable_fields` verifica l’oggetto ErrorInfo serializzato. |
| `CommonModelTest.invocationRequest_recordAccessors` | Input e metadati passano attraverso il parser di invocazione | Equivalente al server · `m1_fixture_cases_pass` copre le rappresentazioni HTTP e `default_max_retries_produces_four_attempts_with_preserved_identity` controlla il body del dispatch. |
| `CommonModelTest.invocationRequest_nullMetadata` | Un invio senza metadati rimane valido | Equivalente · le prove di invocazione e retry inviano body con il solo input. |
| `CommonModelTest.invocationRequest_headersAccessor` | Il record verso il runtime può portare gli header ammessi | Equivalente al dispatch · `default_max_retries_produces_four_attempts_with_preserved_identity` verifica header del body e separazione dagli header di trasporto. |
| `CommonModelTest.invocationRequest_nullHeaders` | Il record Java permette di omettere il campo headers | Specifico dell’involucro Java. I test HTTP Rust esercitano richieste senza header applicativi e il relativo inoltro. |
| `CommonModelTest.invocationRequest_jsonRoundTrip` | Il passaggio JSON conserva metadati e header del record | Equivalente per i due confini del dispatch · la prova di retry osserva input, metadati e header nel corpo su ogni tentativo. |
| `CommonModelTest.invocationRequest_deserializesLegacyBodyWithoutHeaders` | Un body con il solo input viene accettato | Equivalente al server · i casi del contratto HTTP e le prove di retry usano il body storico. |
| `CommonModelTest.invocationResponse_recordAccessors` | L’envelope emette ID, status, output, error e statusCode | Portato al wire · `invocation_and_execution_envelopes_keep_exact_keys_and_nullable_fields` e il contratto HTTP verificano chiavi e null espliciti. |
| `CommonModelTest.invocationResponse_carriesEnvelopeFields` | Status HTTP del runtime e header ammessi entrano nella risposta | Equivalente con D10 · `callback_selected_status_headers_and_encoding_follow_java_source` e la nuova prova del record. |
| `CommonModelTest.invocationResponse_jsonRoundTrip` | Un envelope con 404 marcato conserva header e codifica | Equivalente per composizione · la nuova prova verifica 404, header normalizzato e base64. `cloud_distinguishes_a_marked_function_404_from_an_unregistered_function` verifica la lettura del 404 lungo il dispatch. |
| `CommonModelTest.invocationResponse_deserializesLegacyBody` | Un risultato da un altro nodo senza i campi nuovi è leggibile | Portato · `legacy_remote_response_decodes_without_envelope_extensions` usa il decoder offload e verifica l’output, l’assenza di status e encoding e l’identità terminale. |
| `CommonModelTest.executionStatus_recordAccessors` | La vista include timestamp, esito e dati di cold start | Portato al wire · la prova degli envelope confronta le chiavi e timestamp dati. `retired_retry_discards_the_failed_attempt_cold_start_metadata` verifica l’origine dei campi in esecuzione. |
| `CommonModelTest.executionStatus_carriesEnvelopeFields` | Il polling mantiene status, header e codifica della risposta terminale | Equivalente · `callback_selected_status_headers_and_encoding_follow_java_source` confronta waiter e polling. |
| `CommonModelTest.executionStatus_compatConstructorLeavesEnvelopeFieldsNull` | I campi opzionali mantengono il valore null quando assenti | Portato al wire · la prova verifica la presenza di chiavi statusCode, headers e encoding con null. |
| `CommonModelTest.executionStatus_jsonRoundTrip` | Lo status serializzato mantiene istanti ed envelope | Portato al wire Rust · la prova del record confronta l’esatto JSON di status, timestamp e risultato. Rust espone il tipo come risposta del server. |
| `CommonModelTest.executionStatus_deserializesLegacyBody` | Un client Java legge uno status precedente senza envelope | Specifico dei client Java esistenti. Il server Rust emette le chiavi opzionali esplicite e gli SDK continuano a usare i propri decoder. |
| `CommonModelTest.functionSpec_recordAccessors` | Il record di registrazione conserva nome, immagine e modalità | Portato al protocollo · `deployment_record_keeps_resource_scaling_and_concurrency_fields` legge il documento e riemette gli stessi campi. |
| `CommonModelTest.executionMode_values` | Il wire usa LOCAL, EXTERNAL e DEPLOYMENT | Portato · `public_enum_names_match_java_on_the_json_wire`. |
| `CommonModelTest.runtimeMode_values` | Il wire usa HTTP, STDIO e FILE | Portato · la stessa matrice verifica tutti i modi. |
| `CommonModelTest.scalingStrategy_values` | Il wire usa HPA, INTERNAL e NONE | Portato · la stessa matrice verifica tutti i modi. |
| `CommonModelTest.concurrencyControlMode_values` | Il wire conserva i cinque nomi pubblici dei controller | Portato · la stessa matrice include le forme con suffisso PER_POD. |
| `CommonModelTest.concurrencyControlConfig_recordAccessors` | I limiti per replica, cooldown e soglie mantengono campi e valori | Portato · `deployment_record_keeps_resource_scaling_and_concurrency_fields` riproduce i valori della fixture Java. |
| `CommonModelTest.scalingMetric_recordAccessors` | La metrica conserva tipo e target testuale | Portato · la stessa prova confronta la metrica CPU deserializzata col valore tipizzato. |
| `CommonModelTest.resourceSpec_recordAccessors` | Le risorse conservano CPU decimale e memoria intera | Portato · la stessa prova verifica il JSON di requests e limits. `resources_are_echoed_with_source_numeric_shape` verifica anche il percorso HTTP. |
| `CommonModelTest.scalingConfig_recordAccessors` | Strategia, min, max e controller annidato restano in posizione | Portato · la prova del record confronta il blocco scalingConfig con la fixture. `external_scaling_config_is_kept_as_supplied` verifica l’ingresso HTTP. |
| `HandlerResponseTest.of_withStatusOnly_hasEmptyHeadersAndNoEncoding` | Il wrapper Java di risposta crea il valore predefinito per gli header | Specifico SDK Java. Il server Rust verifica status marcato al confine del wire e conserva il valore prodotto dall’SDK. |
| `HandlerResponseTest.of_withHeaders_keepsThemAsGiven` | Il wrapper Java non riscrive gli header della funzione | Specifico SDK Java. Le prove del port iniziano dalla risposta prodotta dal runtime e applicano la policy server, compresa D10. |
| `HandlerResponseTest.record_nullHeadersAllowed` | Il wrapper Java può avere header null | Specifico SDK Java. Il server Rust esercita i campi opzionali del callback e dell’envelope JSON. |
