# Decisioni sui contratti e scenari non-fixture

Data: 2026-12-01. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Manifest: `tests/contracts/manifest.json`, 40 casi HTTP singoli in
`tests/contracts/core-external.json`.

Questo documento registra le discordanze fra design, codice e test Java, e gli
scenari che non possono essere descritti da una singola richiesta HTTP. Gli
scenari sono **definiti ma non eseguiti** in Task 1: non esiste ancora un server
Rust. Non sostituiscono i test reali di Task 2 e non vanno contati come prove
eseguite.

## Convenzioni delle fixture

- `${UPSTREAM_URL}` è l'URL completo del server loopback avviato da
  `setup.upstream`; va sostituito sia nella `request` sia nella `expected`.
- `${EXECUTION_ID}` non è usato: `setup` non crea esecuzioni. Ogni dipendenza da
  un id di esecuzione è uno scenario nominato qui sotto.
- `jsonSubset` è un sottoinsieme ricorsivo: per gli oggetti ogni chiave attesa
  deve esistere con valore compatibile; per gli array gli elementi attesi
  corrispondono per indice. `bodyBase64: ""` significa body vuoto.
- `requiredHeaders` accetta una stringa letterale o `{"validator": ...}` con
  `uuid`, `timestamp`, `nonempty-string`. `X-Execution-Id` è un UUIDv4-shaped
  id (`InvocationExecutionFactory.newExecutionId`).
- `FunctionResponse` usa `@JsonInclude(NON_NULL)` e `deploymentObjects` è
  `NON_EMPTY`: i campi null e il map vuoto sono omessi. Le fixture delle
  risposte `FunctionResponse` lo verificano con `absentJsonPointers` espliciti
  (per esempio `register-external-valid`).
- `InvocationResponse` e `ExecutionStatus` non hanno `NON_NULL`: tutti i campi
  sono serializzati, anche quando null. Per ogni risposta di invocazione le
  fixture congelano nei `jsonSubset` i campi null pertinenti (`output`, `error`,
  `statusCode`, `headers`, `encoding`), così il confronto non può accettare un
  campo mancante. Un campo omesso e un campo null non sono equivalenti.
- I nomi degli header nel map JSON dell'envelope conservano il casing originale
  (`ResponseHeaderPolicy.filterAllowedHeaders`). Il match HTTP degli header è
  case-insensitive, il contenuto JSON no.

## Discordanze e decisioni registrate

### `executionMode` omesso

Il design M1 dice che un modo omesso risolve a `DEPLOYMENT` e viene rifiutato
con 501 `execution-mode`. In una build Java core-only, con `endpointUrl`
presente, `DeploymentProviderResolver.resolveAndProvision` degrada
`DEPLOYMENT` a `EXTERNAL` e la registrazione risponde 201 con
`degradationReason`. Il caso `register-omitted-execution-mode` conserva
l'aspettativa Java (201, requested `DEPLOYMENT`, effective `EXTERNAL`) e mette il
rifiuto M1 nella `deviation`. Riferimenti:
`DeploymentProviderResolver.java`, `FunctionService.java`,
`ManagedDeploymentFallbackTest.noProvider_withEndpoint_degradesToPool`.
Lo stesso vale per `executionMode: "DEPLOYMENT"` esplicito con `endpointUrl`:
`register-explicit-deployment-with-endpoint` conserva lo stesso oracolo Java
(201, requested `DEPLOYMENT`, effective `EXTERNAL`, `degradationReason`) e mette
il 501 M1 nella `deviation`. Senza `endpointUrl`, la build Java risponde 503
`SERVICE_UNAVAILABLE`
(`ManagedDeploymentFallbackTest.noProvider_withoutEndpoint_rejectsRegistration`,
`FunctionControllerTest.register_providerSelectionFailure_returns503WithMessage`);
il caso `register-deployment-no-endpoint`, che richiede esplicitamente
`DEPLOYMENT`, conserva questo oracolo e mette il 501 M1 nella `deviation`.

### 404 della funzione e 404 dell'invocazione

`FunctionController.get/delete` restituiscono JSON
`FUNCTION_NOT_FOUND` con messaggio. `InvocationController` per
`FunctionNotFoundException` usa `notFound().build()`, quindi 404 con body vuoto.
Le fixture distinguono i due casi: `invoke-function-missing` ha
`bodyBase64: ""`; `get-function-missing` e `delete-function-missing` hanno il
body JSON. Riferimenti: `FunctionControllerTest.get_missingFunction_returns404`,
`delete_missingFunction_returns404`, `ValidationTest.invoke_withValidRequest_callsService`.

### Campo JSON sconosciuto

`application.yml` imposta
`spring.jackson.deserialization.fail-on-unknown-properties: true`. Un campo
sconosciuto in `FunctionSpec` o in `IngressInvocationRequest` viene quindi
rifiutato da WebFlux come `ServerWebInputException`, mappato da
`GlobalExceptionHandler` a 400 `BAD_REQUEST`. Non esiste un test Java HTTP che
verifichi il body esatto; i casi `register-unknown-field` e
`invoke-unknown-field` usano `sourceTest: null` e fissano solo il codice stabile
`BAD_REQUEST`, non il messaggio dipendente dalla route.

### `Idempotency-Key` vuoto

`InvocationController` lega l'header come `String` e `InvocationService` tratta
chiave `null` o `blank` come assenza di chiave (`idempotencyKey.isBlank()`).
Quindi in Java un header vuoto segue il percorso non-keyed. Il caso
`invoke-with-empty-idempotency-key` conserva il 200 Java e registra il rifiuto
M1 (501 `idempotency`, qualsiasi header presente) nella `deviation`; non esiste
un test HTTP Java per l'header vuoto.

### Body della risposta 415

`InvocationPayloadPassthroughTest.whatWasRefusedBeforeIsRefusedTheSameWay`
verifica lo status 415 con `GlobalExceptionHandler` registrato, ma non asserisce
il body. Il caso `invoke-unsupported-media-type` usa il codice stabile
`UNSUPPORTED_MEDIA_TYPE`, derivato da
`GlobalExceptionHandler.handleResponseStatusException` (nome di
`HttpStatus.UNSUPPORTED_MEDIA_TYPE`); il messaggio non è congelato.

### Status upstream fuori contratto

`ExternalDispatcher` accetta dall'upstream anche uno status di tre cifre fuori
da `[200,599]`; con `X-NanoFaaS-Function-Status: true` non lo passa attraverso,
ma lo converte in errore di piattaforma 502 `EXTERNAL_ERROR`
(`dispatch_functionStatusMarkerWithOutOfRangeStatus_isPlatformErrorNotPassthrough`).
Il caso `invoke-external-marked-out-of-range` usa upstream 999 e attende 502.

### Scadenze del waiter e dell'upstream

`ReactiveInvocationCoordinator.invokeAttached` usa `X-Timeout-Ms` come budget
del waiter quando presente, altrimenti il `timeoutMs` della funzione (righe 125
e 147); lo stesso `timeoutMs` limita la chiamata `ExternalDispatcher.dispatch`.
Se il chiamante non manda `X-Timeout-Ms` e il budget del waiter coincide con la
latenza dell'upstream, 408 (waiter) e 504 (`EXTERNAL_TIMEOUT`) scadono insieme e
lo status diventa una corsa. Le fixture separano esplicitamente le due scadenze:

- `invoke-external-timeout`: funzione `timeoutMs=200`, upstream ritardato di
  2000 ms, `X-Timeout-Ms=5000` nel request. L'upstream scade a 200 ms e produce
  deterministicamente 504 `EXTERNAL_TIMEOUT`.
- `invoke-waiter-timeout`: funzione `timeoutMs=5000`, upstream ritardato di
  2000 ms, `X-Timeout-Ms=10`. Il waiter scade deterministicamente prima e
  risponde 408; la continuazione dell'esecuzione condivisa è lo scenario S1,
  non una singola fixture.

Riferimenti: `ReactiveInvocationCoordinator.java`,
`InvocationResponseMapper.timeoutResponse`, `ExternalDispatcher.java`,
`ExternalDispatcherTimeoutTest.dispatch_slowServer_returnsPoolTimeout`,
`WaiterTimeoutHttpContractTest.waiterTimeoutReturns408WithoutFunctionStatusMarker`.

### Header di risposta e casing

`ResponseHeaderPolicy` conserva il casing originale degli header ammessi dentro
`InvocationResponse.headers`; `InvocationController.toResponse` copia quegli
header sulla risposta esterna tranne `Content-Type`. Le fixture usano
`Content-Type` e `Retry-After` come sono stati inviati dall'upstream e non
normalizzano il map JSON. Task 2 deve verificare esplicitamente se il client
Rust può preservare il casing; non va nascosto rendendo il confronto JSON
case-insensitive.

**Decisione D10, approvata dall'utente il 2026-12-01:** Rust normalizza in
minuscolo le chiavi della mappa JSON `headers`, usando un client HTTP standard.
I valori e gli SDK restano invariati. Le fixture qui conservano il comportamento
Java; il runner Rust applica esplicitamente D10 alla sola mappa attesa e verifica
che le chiavi effettive siano minuscole. Il resto del confronto JSON resta
sensibile al casing. Questo scostamento è permanente, non una `deviation` M1
destinata a sparire in M2; supera la richiesta di preservazione nel paragrafo
precedente per l'implementazione Rust.

## Mappatura della tabella M1 del design

| Caso M1 | Fixture | Scostamento |
|---|---|---|
| Registrazione non EXTERNAL, modo omesso/DEPLOYMENT | `register-omitted-execution-mode`, `register-explicit-deployment-with-endpoint`, `register-deployment-no-endpoint` | 501 `execution-mode` |
| Registrazione LOCAL | `register-explicit-local` | 501 `execution-mode` |
| `maxRetries` effettivo > 0, default Java 3 | `register-external-maxretries-omitted` | 501 `retry` |
| `maxRetries` esplicito > 0 | `register-external-maxretries-positive` | 501 `retry` |
| `Idempotency-Key` presente non vuoto | `invoke-with-idempotency-key` | 501 `idempotency` |
| `Idempotency-Key` presente vuoto | `invoke-with-empty-idempotency-key` | 501 `idempotency` |
| Callback internal complete | `callback-internal-complete` | 501 `callback` |
| Enqueue senza async-queue | `enqueue-without-async-queue` | nessuno: 501 vuoto come Java |
| Flag assente, configurazione persistente, catalogo volatile | S8, S9, S10 | errore di avvio / limitazione dichiarata |

Il body comune dei rifiuti M1 è
`{"error":"PORTING_CAPABILITY_UNAVAILABLE","message":"Capability unavailable in experimental M1","capability":"<id>"}`,
con `<id>` uguale a `execution-mode`, `retry`, `idempotency` o `callback`. Il
caso `enqueue-without-async-queue` non usa questo body: resta il 501 vuoto Java.

## Scenari nominati (non eseguibili come una sola richiesta)

Copertura Task 2c (2026-12-01): S1 e S3–S7 sono eseguiti da
`crates/control-plane/tests/lifecycle_capacity.rs` con listener TCP reali e
upstream fittizio con gate; S8–S10 restano coperti da
`tests/process_lifecycle.rs`; S2 resta differito a M2; S11 è lavoro Codex e non
è rivendicato qui. Le fixture congelate non sono state modificate; D10 resta
invariato (chiavi della mappa `headers` in minuscolo, valori invariati).

### S1 `waiter-timeout-shared-execution` — M1, coperto da Task 2c

Perché non è una fixture: serve un'esecuzione in corso, un budget del waiter che
scade e una lettura successiva; `setup` non crea esecuzioni.

Setup: server M1 con `--experimental-in-memory`, senza async-queue. Registrare
`slow` EXTERNAL con `endpointUrl=${UPSTREAM_URL}`, `timeoutMs=5000`,
`concurrency=1`, `queueSize=10`, `maxRetries=0`. L'upstream è controllato dal
test: accetta la richiesta, segnala l'avvio del dispatch e **trattiene** la
risposta finché il test non apre il gate; quando il gate si apre risponde 200
`application/json` con body `{"message":"late"}`. Nessun `sleep` fisso decide
un'asserzione: il budget del chiamante (10 ms) scade molto prima che il gate
possa essere aperto, e il gate resta chiuso finché le asserzioni sul 408 e sullo
stato non terminale non sono state fatte. La fixture `invoke-waiter-timeout`
congela solo la risposta 408; la continuazione dell'esecuzione resta questo
scenario nominato.

Passi e asserzioni:

1. `POST /v1/functions/slow:invoke` con `X-Timeout-Ms: 10` e body
   `{"input":"p"}`. Atteso: 408; `X-Execution-Id` UUID; nessun
   `X-NanoFaaS-Function-Status`; body `status="timeout"`, `executionId` uguale
   all'header, `output`/`error`/`statusCode`/`headers`/`encoding` null; nessun
   campo pubblico `waiterTimedOut`.
2. Con il gate ancora chiuso, `GET /v1/executions/{id}`: 200; `status` in
   `{queued,running}`, non terminale; nessun `timeout` fabbricato.
3. Aprire il gate. Attendere il completamento con polling bounded (entro 2 s,
   senza assumere un ritardo fisso): `GET /v1/executions/{id}` restituisce 200,
   `status="success"`, `executionId` invariato, `startedAt` e `finishedAt`
   presenti; per un'esecuzione sync senza chiave `output`, `statusCode`,
   `headers` ed `encoding` sono null.
4. L'upstream ha ricevuto esattamente una richiesta; non c'è un secondo
   dispatch.

Riferimenti: `WaiterTimeoutHttpContractTest.waiterTimeoutReturns408WithoutFunctionStatusMarker`
(variante Java con chiave), `ReactiveInvocationCoordinator.invokeAttached`
(budget per-waiter, righe 125 e 147), `InvocationResponseMapper.timeoutResponse`,
`InvocationResponseMapperTest.toStatus_regression_plainSuccess_hasNullEnvelope`,
`InvocationControllerTest.getExecution_found_returns200`, `openapi/core.yaml`
(408 e `ExecutionStatus`). In M1 l'invoke con chiave è 501: questo scenario usa
il percorso keyless; la variante keyed/replay è S2 (M2).

### S2 `late-callback-after-waiter-timeout` — M2, differito

Non eseguibile in M1: idempotenza e callback sono rifiutati con 501. Serve per
verificare che un callback tardivo o duplicato non completi due volte
un'epoch errata e non rilasci due volte le risorse.

Passi e asserzioni: invoke con `Idempotency-Key` e `X-Timeout-Ms: 10` → 408
senza marker, esecuzione ancora viva; `POST /v1/internal/executions/{id}:complete`
con risultato di successo → 204; secondo invoke con la stessa chiave → 200 con
lo stesso `executionId` e l'output del callback; `GET /v1/executions/{id}` →
`status="success"`; la risposta HTTP tardiva dell'upstream non sovrascrive il
risultato; il conteggio delle risorse in volo torna a zero una sola volta.
Riferimenti: `WaiterTimeoutHttpContractTest`, `DispatchLifecycleAndCancellationTest.doubleCallbackReleasesCapacityOnce`,
`IdempotentRetentionContractTest`.

### S3 `header-forging-and-connection-nominations` — M1, coperto da Task 2c

Perché non è una fixture: l'aspettativa riguarda gli header ricevuti
dall'upstream, non la risposta al chiamante. Serve un upstream che registra la
richiesta.

Setup: funzione EXTERNAL `echo`, `maxRetries=0`; upstream che cattura header e
body e risponde 200 JSON.

Invoke con body
`{"input":"p","headers":{"authorization":"forged"}}` e header reali:
`Authorization: Bearer real`, `Connection: X-Hop-Data`,
`X-Hop-Data: secret`, `X-Tenant: acme`, una seconda occorrenza
`Connection: X-Second-Hop` e `X-Second-Hop: two`.

Asserzioni sull'upstream:

- il body ricevuto è
  `{"input":"p","metadata":...,"headers":{...}}` e il map `headers` contiene
  `authorization: Bearer real` e `x-tenant: acme`;
- `authorization: forged` non compare: il map del body viene sovrascritto dagli
  header reali, mai fuso;
- non compaiono `connection`, `x-hop-data`, `x-second-hop`, `host`,
  `content-length`, `x-execution-id`, `x-trace-id`, `x-dispatch-attempt`,
  `x-timeout-ms`, `idempotency-key`, `traceparent`, `tracestate`;
- l'upstream riceve gli header di trasporto `X-Execution-Id` e
  `X-Dispatch-Attempt` aggiunti dal dispatcher, non quelli del chiamante.

La risposta al chiamante è 200 con envelope `success`. Riferimenti:
`InvocationControllerTest.invokeSync_capturesCallerHeadersIntoRequest`,
`invokeSync_connectionNominatedHeadersAreStrippedFromCallerHeaders`,
`invokeSync_everyConnectionHeaderIsConsultedNotJustTheFirst`,
`invokeSync_callerCannotForgeHeadersViaBody`,
`RawPayloadDispatchTest.theRuntimeReceivesThePayloadTextInsideTheUsualEnvelope`.

### S4 `ingress-body-limit` — M1, coperto da Task 2c

Perché non è una fixture: il limite è configurazione di processo, non parte di
`setup`.

Setup: server con `nanofaas.invocation-capacity.ingress-body-bytes=64`, senza
async-queue.

Asserzioni:

1. `POST /v1/functions/missing:invoke` con `Content-Length` dichiarato 65 →
   413, body vuoto, prima del parsing e prima di rate/replay; upstream non
   contattato.
2. Body chunked che supera 64 byte → 413, body vuoto; la connessione resta
   usabile e una richiesta successiva di 64 byte raggiunge il routing normale
   (404 funzione assente).
3. Body esattamente 64 byte → 404, non 413.
4. Trentadue `:enqueue` oversize → 413 ciascuno; il successivo `:enqueue`
   bounded → 404, senza stato di rifiuto residuo.

Riferimenti: `IngressBodyLimitHttpTest.declaredContentLengthAboveTheLimitReturns413BeforeControllerParsing`,
`chunkedBodyCrossingTheLimitReturns413AndTheConnectionRemainsUsable`,
`bodyExactlyAtTheLimitReachesNormalRouting`,
`repeatedOversizedBodiesLeaveNoIngressStateThatRejectsTheNextBoundedBody`,
`IngressBodyLimitWebFilter.java`.

### S5 `upstream-connection-refused` — M1, coperto da Task 2c

Perché non è una fixture: `setup.upstream` descrive un server attivo; serve una
porta loopback riservata e chiusa.

Registrare una funzione EXTERNAL con endpoint
`http://127.0.0.1:<porta-chiusa>/invoke`, `timeoutMs=1000`, `maxRetries=0`.
Invocare: atteso 502, envelope `status="error"`, `error.code="EXTERNAL_ERROR"`,
`statusCode=502`, nessun `X-NanoFaaS-Function-Status`, `X-Execution-Id` UUID,
nessun `Retry-After`; l'upstream non riceve richieste. Riferimenti:
`ExternalDispatcherTimeoutTest.dispatch_connectionRefused_remainsExternalError`,
`ExternalDispatcherTest.connectionRefusalHasNoRetryHint`.

### S6 `execution-status-lifecycle` — M1, coperto da Task 2c

Perché non è una fixture: serve l'id di un'esecuzione completata, che `setup`
non crea.

Registrare EXTERNAL `maxRetries=0` con upstream 200 JSON. Invocare in modo
sincrono: 200, envelope `success`, `X-Execution-Id` UUID. Poi
`GET /v1/executions/{id}`: 200, `status="success"` **immediatamente**, senza
ammettere `queued`/`running`: il test è quiescente, senza pressione di
retention o di coda che possa ritardare la pubblicazione dello stato.
`executionId` uguale, `startedAt`/`finishedAt` presenti; per l'esecuzione
keyless `output`, `statusCode`, `headers`, `encoding` null.
`GET /v1/executions/missing` → 404 (coperto anche dalla fixture
`get-execution-missing`). Riferimenti:
`ControlPlaneApiTest.issue009_schedulerCompletesLocalInvocation`,
`InvocationResponseMapperTest.toStatus_regression_plainSuccess_hasNullEnvelope`,
`InvocationControllerTest.getExecution_found_returns200`, `openapi/core.yaml`.

### S7 `m1-unsupported-rejections-do-not-dispatch` — M1, coperto da Task 2c

Perché non è una fixture: le fixture verificano il 501, ma non provano che
l'upstream non venga contattato e che il catalogo non venga mutato.

Setup: server M1 con `--experimental-in-memory`, upstream che conta le
richieste, funzione EXTERNAL `maxRetries=0`.

Asserzioni:

- invoke con `Idempotency-Key` non vuoto → 501
  `PORTING_CAPABILITY_UNAVAILABLE`/`idempotency`, nessun `X-Execution-Id`,
  upstream count 0;
- invoke con `Idempotency-Key` vuoto → stesso 501 e upstream count 0;
- registrazione `DEPLOYMENT` o `LOCAL` → 501 `execution-mode`; `GET
  /v1/functions/{name}` → 404; upstream count 0;
- registrazione EXTERNAL con `maxRetries=1` → 501 `retry`; `GET` → 404;
  upstream count 0;
- `POST /v1/internal/executions/{id}:complete` → 501 `callback`; nessuna
  mutazione osservabile (`GET /v1/executions/{id}` resta 404);
- `:enqueue` senza async-queue → 501 body vuoto; upstream count 0.

Tutti i rifiuti precedono ammissione e dispatch. Riferimenti: tabella M1 del
design (`docs/superpowers/specs/2026-12-01-rust-port-design.md`),
`InvocationController.java`, `FunctionController.java`,
`CoreOnlyApiTest.asyncEnqueueReturns501WhenAsyncQueueModuleIsNotLoaded`.

### S8 `startup-requires-experimental-in-memory` — M1 (processo), coperto da process_lifecycle.rs

Perché non è una fixture: riguarda l'avvio del processo, non una richiesta HTTP.

Senza `--experimental-in-memory`, con porte API e management libere: il processo
termina con exit code diverso da zero entro 5 s; nessuna connessione TCP viene
accettata sulle due porte; la diagnostica nomina il flag mancante; nessun file
di catalogo viene creato.

Con il flag: il processo resta attivo; `GET /actuator/health` sulla porta
management restituisce 200 `{"status":"UP"}`; `GET /healthz` sulla porta API non
restituisce 200 (404). Riferimenti: design M1, `application.yml`.

### S9 `startup-refuses-persistent-catalog-config` — M1 (processo), coperto da process_lifecycle.rs

Perché non è una fixture: configurazione di processo.

Con `--experimental-in-memory` e una configurazione di persistenza del catalogo
non supportata (per esempio un percorso `nanofaas.registry.path` o una modalità
persistente), il processo termina con exit code diverso da zero **prima** di
aprire le porte; la diagnostica nomina la chiave/opzione non supportata; nessun
file di catalogo viene scritto; nessuna porta accetta connessioni. Il test
verifica il fail-closed, non un messaggio esatto non ancora definito.
Riferimenti: `application.yml`, `FunctionCatalog.java`,
`FunctionCatalogProperties.java`, design M1.

### S10 `volatile-catalog-restart` — M1 (processo), coperto da process_lifecycle.rs

Perché non è una fixture: richiede arresto e riavvio.

Con `--experimental-in-memory`: registrare una funzione EXTERNAL; `GET
/v1/functions` la elenca. Arrestare e riavviare con lo stesso flag: `GET
/v1/functions` è vuoto; la diagnostica di avvio dichiara esplicitamente il
catalogo volatile/in-memory; nessun file di persistenza viene creato al percorso
configurato o predefinito. È una limitazione M1 dichiarata, non una parità con
il catalogo durevole Java; M2 introduce la persistenza. Riferimenti: design M1,
`application.yml`, `FunctionCatalogProperties.java`.

### S11 `management-health-and-no-healthz` — M1, verificato

Perché non è una fixture: la porta management e le probe non sono parte di
`setup`.

Con il flag sperimentale: `GET /actuator/health` sulla porta management → 200
`{"status":"UP"}`; `GET /actuator/health/readiness` e
`/actuator/health/liveness` → 200 UP; `GET /healthz` sulla porta API → 404 (non
200); `GET /actuator/prometheus` sulla porta management → 200. Riferimenti:
`ControlPlaneApiTest.issue018_healthEndpointIsUp`,
`issue017_prometheusMetricsExposed`, `application.yml`, design M1.
Verificato da `registry_management.rs` e dai cinque test `observability.rs`: le
metriche leggono i contatori reali e non eseguono manutenzione durante lo scrape.

## Copertura residua dichiarata

Non coperto da questo corpus, da affrontare nei task successivi:

- `PATCH /v1/functions/{name}`, `PUT/GET /v1/functions/{name}/replicas`,
  pending removal 409, mutazioni del catalogo: M2/M4.
- Rate limiting, queue-full 429 e async-queue reale: M2/M3. Le quote di
  ammissione execution/input/waiter e la saturazione diretta di concorrenza
  (`429` con body vuoto) sono invece coperte in M1 da Task 2c; non esistono
  fixture di processo per rate limiting o coda.
- Idempotenza completa (replay, 409 busy, 410 gone), retry/backoff, callback
  duplicati e tardivi: M2; S2 ne definisce solo il lifecycle principale.
- `LOCAL` come esecuzione reale: M1 rifiuta la registrazione; M2.
- Limiti di profondità/complessità/annidamento JSON: nessun test Java con un
  budget letterale utilizzabile come oracolo. I conteggi token sono pinnati da
  `input_shape_review.rs`; Task 2c verifica via HTTP il confine esatto e il
  cleanup delle risorse per input vicini ai limiti, non una fixture inventata.
- Risposte upstream 2xx vuote, JSON scalari, body marcato malformato e codici
  runtime non riconosciuti: i test Java esistono
  (`ExternalDispatcherTest.poolDispatchHandlesEmptySuccessfulResponse`,
  `RawPayloadDispatchTest.scalarResultsAreStillPlainValues`,
  `aStructuredResultThatIsNotValidJsonIsStillAPlatformError`,
  `dispatch_functionStatusMarkerPresent_malformedBodyIsExternalErrorNotSilentNull`)
  ma non sono stati congelati come fixture in questo corpus.
- `GET /v1/functions` con più funzioni e ordinamento: coperto solo il caso a una
  funzione.
- OpenAPI composto e route `/openapi.yaml`: Task 4. CLI: Task 3. SDK invariati:
  M2/M6.
- Confronto Java/Rust e test Java eseguiti: non eseguiti in Task 1; Java non è
  disponibile localmente e non si creano VM.
