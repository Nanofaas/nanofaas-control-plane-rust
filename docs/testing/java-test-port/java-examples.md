# Funzioni di esempio Java e servizio warm-echo

Questi 52 metodi appartengono a funzioni e servizi eseguiti dietro il
control plane. Le prove degli handler si eseguono dalla copia Java
fissata nell’inventario. I casi di trasporto condiviso puntano anche al
confine corrispondente del server Rust.

| Metodo Java | Invariante | Evidenza |
| --- | --- | --- |
| `BinaryEnvelopeHandlerTest.returns_fixed_base64_binary_envelope` | La funzione produce l’envelope binario canonico. | La prova Rust `m1_fixture_cases_pass` esercita il contratto del server con un upstream simulato. Il caso `invoke-external-binary` verifica output base64 e header. Il produttore resta nella suite Java. |
| `FigletHandlerTest.rendersAsciiArt` | Il testo è trasformato in ASCII art. | Suite dell’esempio Java. Il confronto con il programma figlet dipende dall’eseguibile locale. |
| `FigletHandlerTest.acceptsStringInput` | È accettato anche un input stringa. | Suite dell’esempio Java. Il confronto con il programma figlet dipende dall’eseguibile locale. |
| `FigletHandlerTest.rejectsBlankText` | Il testo vuoto o composto da spazi è rifiutato. | Suite dell’esempio Java. Il confronto con il programma figlet dipende dall’eseguibile locale. |
| `FigletHandlerTest.supportsCustomFont` | Si può specificare un font esistente. | Suite dell’esempio Java. Il confronto con il programma figlet dipende dall’eseguibile locale. |
| `FigletHandlerTest.fallsBackOnUnknownFont` | Un font sconosciuto usa il font di fallback. | Suite dell’esempio Java. Il confronto con il programma figlet dipende dall’eseguibile locale. |
| `FigletHandlerTest.outputMatchesSystemFiglet` | L’output coincide con il comando di sistema. | Suite dell’esempio Java. Il confronto con il programma figlet dipende dall’eseguibile locale. |
| `HandlerEnvelopeHandlerTest.returns_the_body_and_lower_case_caller_header` | La funzione restituisce il body e legge un header del chiamante con la chiave minuscola. | Il test Rust `forwarded_caller_header_keeps_obs_text_in_json` verifica la chiave e il valore consegnati al runtime. La suite Java verifica come la funzione li usa. |
| `JsonTransformLiteContractTest.operationNameIsIndependentFromDefaultLocale` | Il nome dell’operazione è indipendente dal locale JVM. | Suite dell’esempio Java Lite; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformLiteContractTest.satisfiesSharedContract` | L’handler passa i dati del contratto condiviso. | Suite dell’esempio Java Lite; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformHandlerTest.satisfiesSharedContract` | L’handler passa i dati del contratto condiviso. | Suite dell’esempio Java; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformHandlerTest.countByGroup` | Il conteggio raggruppa per chiave. | Suite dell’esempio Java; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformHandlerTest.sumByGroup` | La somma raggruppa per chiave. | Suite dell’esempio Java; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformHandlerTest.aggregateByGroup` | L’aggregazione combina i risultati per gruppo. | Suite dell’esempio Java; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformHandlerTest.operationNamesAreIndependentOfTheDefaultLocale` | I nomi delle operazioni sono indipendenti dal locale JVM. | Suite dell’esempio Java; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformHandlerTest.missingGroupByReturnsError` | La chiave di raggruppamento obbligatoria manca. | Suite dell’esempio Java; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformHandlerTest.missingValueFieldForSumReturnsError` | Il campo del valore da sommare è obbligatorio. | Suite dell’esempio Java; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformHandlerTest.unknownOperation_returnsUnknownMessage` | Un’operazione ignota restituisce il relativo errore. | Suite dell’esempio Java; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformHandlerTest.nonMapInput_returnsError` | È rifiutato un input privo della forma attesa. | Suite dell’esempio Java; l’aggregazione dei dati appartiene alla funzione. |
| `JsonTransformHandlerTest.defaultOperationIsCount` | L’operazione omessa produce un conteggio. | Suite dell’esempio Java; l’aggregazione dei dati appartiene alla funzione. |
| `QrCodeHandlerTest.returnsBase64PngEnvelope` | L’output PNG è codificato in base64 nell’envelope. | Suite dell’esempio Java. Il trasporto binario del server è esercitato da `m1_fixture_cases_pass`. |
| `QrCodeHandlerTest.rejectsInvalidInput` | L’input fuori contratto è rifiutato. | Suite dell’esempio Java. Il trasporto binario del server è esercitato da `m1_fixture_cases_pass`. |
| `RomanNumeralLiteTest.satisfiesSharedContract` | L’handler passa i dati del contratto condiviso. | Suite dell’esempio Java Lite; conversione e validazione del numero appartengono alla funzione. |
| `RomanNumeralLiteTest.convertsCanonicalValues` | La conversione produce i valori canonici. | Suite dell’esempio Java Lite; conversione e validazione del numero appartengono alla funzione. |
| `RomanNumeralLiteTest.validatesInput` | I valori fuori contratto sono rifiutati. | Suite dell’esempio Java Lite; conversione e validazione del numero appartengono alla funzione. |
| `RomanNumeralHandlerTest.satisfiesSharedContract` | L’handler passa i dati del contratto condiviso. | Suite dell’esempio Java; conversione e validazione del numero appartengono alla funzione. |
| `RomanNumeralHandlerTest.convertsKnownValues` | La conversione produce i valori noti. | Suite dell’esempio Java; conversione e validazione del numero appartengono alla funzione. |
| `RomanNumeralHandlerTest.handleReturnsMissingFieldError` | Il campo numerico è obbligatorio. | Suite dell’esempio Java; conversione e validazione del numero appartengono alla funzione. |
| `RomanNumeralHandlerTest.handleReturnsRomanForValidNumber` | Un valore valido produce il numero romano. | Suite dell’esempio Java; conversione e validazione del numero appartengono alla funzione. |
| `RomanNumeralHandlerTest.handleRejectsOutOfRangeNumber` | Un valore fuori intervallo è rifiutato. | Suite dell’esempio Java; conversione e validazione del numero appartengono alla funzione. |
| `WordStatsLiteContractTest.wordNormalizationIsIndependentFromDefaultLocale` | La normalizzazione delle parole è indipendente dal locale JVM. | Suite dell’esempio Java Lite; conteggio e normalizzazione appartengono alla funzione. |
| `WordStatsLiteContractTest.satisfiesSharedContract` | L’handler passa i dati del contratto condiviso. | Suite dell’esempio Java Lite; conteggio e normalizzazione appartengono alla funzione. |
| `WordStatsHandlerTest.satisfiesSharedContract` | L’handler passa i dati del contratto condiviso. | Suite dell’esempio Java; conteggio, normalizzazione e ordinamento appartengono alla funzione. |
| `WordStatsHandlerTest.basicTextAnalysis` | L’handler calcola le statistiche del testo. | Suite dell’esempio Java; conteggio, normalizzazione e ordinamento appartengono alla funzione. |
| `WordStatsHandlerTest.topNLimitsResults` | Top N limita i risultati. | Suite dell’esempio Java; conteggio, normalizzazione e ordinamento appartengono alla funzione. |
| `WordStatsHandlerTest.duplicateWordsCounted` | Le ripetizioni contribuiscono al conteggio. | Suite dell’esempio Java; conteggio, normalizzazione e ordinamento appartengono alla funzione. |
| `WordStatsHandlerTest.caseFoldingIsIndependentOfTheDefaultLocale` | Il case folding è indipendente dal locale JVM. | Suite dell’esempio Java; conteggio, normalizzazione e ordinamento appartengono alla funzione. |
| `WordStatsHandlerTest.stringInputTreatedAsText` | Un input stringa è analizzato come testo. | Suite dell’esempio Java; conteggio, normalizzazione e ordinamento appartengono alla funzione. |
| `WordStatsHandlerTest.emptyTextReturnsError` | Il testo vuoto è rifiutato. | Suite dell’esempio Java; conteggio, normalizzazione e ordinamento appartengono alla funzione. |
| `InvokeControllerTest.issue014_invokeContractReturnsInput` | La funzione restituisce il payload anche nel callback. | Il lato ricevente Rust è coperto da `callback_completes_held_caller_and_keeps_capacity_until_drain`. La suite warm-echo verifica il produttore. |
| `InvokeControllerTest.invokeUsesExecutionIdFromHeader` | Il callback usa l’ID di esecuzione dell’header. | La suite warm-echo verifica il produttore. `default_max_retries_produces_four_attempts_with_preserved_identity` verifica l’ID inviato dal control plane. |
| `InvokeControllerTest.invokeUsesEnvExecutionIdWhenHeaderNotProvided` | Senza header il callback usa l’ID fornito via ambiente. | La precedenza nel produttore del callback è verificata nella suite warm-echo. |
| `InvokeControllerTest.invokeHeaderTakesPrecedenceOverEnv` | L’ID dell’header prevale sull’ambiente nel callback. | La precedenza nel produttore del callback è verificata nella suite warm-echo. |
| `InvokeControllerTest.invokePropagatesTraceIdToCallback` | Il callback propaga l’ID di trace. | La suite warm-echo verifica il produttore. `repeated_trace_header_uses_spring_string_binding` verifica il passaggio dell’ID dal control plane al runtime. |
| `InvokeControllerTest.invokePropagatesNullTraceIdWhenHeaderNotProvided` | Il callback lascia assente l’ID di trace non fornito. | Il produttore e il corpo esatto sono verificati nella suite warm-echo. |
| `WarmEchoApplicationTest.issue015_contextLoads` | Si avvia il contesto applicativo Spring. | Specifico del servizio Java. |
| `WarmEchoApplicationTest.main_startsApplication` | L’entry point avvia l’applicazione Spring. | Specifico del servizio Java. |
| `TraceLoggingFilterHeaderPriorityTest.executionId_fromHeader_takesPriorityOverEnv` | L’ID dell’header prevale sull’ambiente nel contesto di log del servizio. | Specifico del filtro MDC warm-echo. |
| `TraceLoggingFilterHeaderPriorityTest.executionId_noHeader_fallsBackToEnv` | Il filtro usa l’ID da ambiente in assenza dell’header. | Specifico del filtro MDC warm-echo. |
| `TraceLoggingFilterHeaderPriorityTest.bothHeaders_setCorrectMdcEntries` | Entrambi gli header alimentano il contesto di log del servizio. | Specifico del filtro MDC warm-echo. |
| `TraceLoggingFilterHeaderPriorityTest.mdcCleanedUp_evenOnException` | Il filtro rimuove il contesto MDC dopo un’eccezione. | Specifico del filtro MDC warm-echo. |
| `TraceLoggingFilterTest.issue016_traceIdStoredInMdc` | L’ID di trace è nel contesto MDC del servizio. | Specifico del filtro MDC warm-echo. |

## Verifiche locali

Gradle ha registrato 54 esecuzioni senza errori o skip, di cui 13 per
warm-echo. La prima esecuzione offline richiedeva una dipendenza Spring
Boot non presente in cache. La configurazione AOT di warm-echo appartiene alla
build di quel servizio ed è trattato nella [scheda tooling](build-tooling.md).

```sh
./gradlew --no-daemon -PjavaVersion=25 :services:java:warm-echo:test \
  :functions:java:binary-envelope:test :functions:java:figlet:test \
  :functions:java:handler-envelope:test :functions:java:json-transform:test \
  :functions:java:json-transform-lite:test :functions:java:qr-code:test \
  :functions:java:roman-numeral:test :functions:java:roman-numeral-lite:test \
  :functions:java:word-stats:test :functions:java:word-stats-lite:test
```
