# Decisioni sui contratti e scenari non-fixture

Data: 2026-12-01. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Manifest: `tests/contracts/manifest.json`, 108 sorgenti pinnate, 40 casi HTTP
singoli in `tests/contracts/core-external.json`, 15 scenari M2 e 72 chiavi di
configurazione in `tests/contracts/m2-scenarios.json`.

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

### Registrazione senza provider dopo Java #387

Per la registrazione di una funzione il riferimento aggiornato è
[Java 08b2d889](https://github.com/Nanofaas/nanofaas-control-plane-java/pull/387). Dopo la
validazione, `DEPLOYMENT` esplicito o implicito richiede un provider.
In sua assenza il server restituisce `503 SERVICE_UNAVAILABLE` prima
di modificare il catalogo. Il messaggio include il nome della funzione.
L'URL da solo non abilita `EXTERNAL`. Il rifiuto di `:enqueue` senza
coda asincrona continua a usare 501.

Le fixture M1 rimangono storiche. In `external_contract`, i casi
`register-omitted-execution-mode` e `register-explicit-deployment-with-endpoint`
ora usano la risposta Java di `register-deployment-no-endpoint` per lo stesso
nome. Le altre richieste usano la risposta Java originale. La matrice con
e senza URL è verificata da `experimental_refusals_precede_registration`.

### `executionMode` omesso nella baseline M1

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
| Callback internal complete | `callback-internal-complete` | M1: 501 `callback`; Task 2a: aspettativa Java originale `204` |
| Enqueue senza async-queue | `enqueue-without-async-queue` | nessuno: 501 vuoto come Java |
| Flag assente, configurazione persistente, catalogo volatile | S8, S9, S10 | errore di avvio / limitazione dichiarata |

Il body comune dei rifiuti M1 è
`{"error":"PORTING_CAPABILITY_UNAVAILABLE","message":"Capability unavailable in experimental M1","capability":"<id>"}`,
con `<id>` uguale a `execution-mode`, `retry`, `idempotency` o `callback` nella
slice M1. Task 2a rimuove solo `callback`: gli altri rifiuti restano. Il caso
`enqueue-without-async-queue` non usa questo body: resta il 501 vuoto Java.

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
- `POST /v1/internal/executions/{id}:complete` → M1: 501 `callback`; Task 2a:
  `204` con body vuoto e nessuna mutazione per un'esecuzione sconosciuta
  (`GET /v1/executions/{id}` resta 404);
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

## Task 1 M2 — contratti core aggiuntivi congelati (2026-12-01)

Questa sezione è **preparazione di sorgenti e contratti**, non implementazione:
non compila Rust, non esegue carichi, non modifica gli script di misura né gli
artefatti e non rimuove gli scostamenti M1. Le asserzioni sono lette dai
sorgenti e dai test Java pinnati; i test Java non sono stati eseguiti in questa
consegna. Sono stati eseguiti il checker e i suoi test Python. Il manifest pinna
108 sorgenti, conserva le 40 fixture M1 invariate e aggiunge 15 scenari M2 e 72
chiavi di configurazione in `tests/contracts/m2-scenarios.json`. Gli scenari
sono inventario e non vengono eseguiti da un runner generico: le prove
eseguibili restano test d'integrazione nominati nei task successivi.

### Callback internal complete

La route è `POST /v1/internal/executions/{executionId}:complete` (prefisso
`/v1` di classe) e restituisce sempre 204 quando la richiesta è valida, anche
per un'esecuzione sconosciuta o già terminale. Il body è un `InvocationResult`.
`InvocationController.parseDispatchAttempt` tratta `X-Dispatch-Attempt` così:

- header assente, vuoto/blank, non numerico o non positivo → `null`;
- intero positivo → valore dell'attempt.

Con `null` viene usato il percorso legacy
`completeExecution(executionId, result)`: il fencing è **non specificato** in
Java. Non va trasformato in un rifiuto 4xx né in un fence implicito. Con un
intero positivo, `AttemptCompletion.completeUnderLock` scarta la completion se
`currentTask.attempt() != completedAttempt`; un callback tardivo, duplicato o
riferito a un'epoch precedente resta 204 e non sostituisce l'outcome scelto.
Un callback tardivo dopo un 408 del waiter può completare l'esecuzione
condivisa; la risposta HTTP tardiva dell'upstream non la sovrascrive. Il rilascio
della capacità fisica resta legato al drain del trasporto, non alla completion
logica.

Contraddizione OpenAPI: `openapi/core.yaml` non dichiara né la route internal
né `X-Dispatch-Attempt`. Task 2 deve aggiornare OpenAPI/documentazione insieme
all'implementazione. **Task 2a (2026-12-01):** la route internal è implementata;
il runner delle fixture seleziona ora l'aspettativa Java originale `204` per
`callback-internal-complete` (la fixture resta invariata, il 501 non è più
applicato). Il documento OpenAPI Rust resta un sottoinsieme pubblico e continua
a escludere la route internal, ma descrive l'incremento 2a e mantiene `retry`,
`idempotency` e `LOCAL` come non disponibili. Il completamento callback seleziona
un solo esito logico, rilascia la prenotazione di esecuzione al settlement e
mantiene input fisico e concorrenza fino al drain; la GET keyless SYNC conserva
`statusCode` e il solo header `X-NanoFaaS-Terminal-Execution-Id` (chiave
minuscola per D10), con `output` null.

### Callback, output archiviato e capacità fisica

I tre scenari callback usano invoke sincrone senza `Idempotency-Key`. In Java
`ExecutionRecord.readableAfterFinishing` è vero solo per ASYNC o per una
esecuzione con chiave; `toOutcome` azzera `output` per una SYNC keyless
(`ExecutionRecord.java`, righe 109-110 e 187+).
`InvocationResponseMapper.toStatus(String, Outcome)` restituisce quindi
`status="success"` con `output=null` per una GET terminale keyless. Il risultato
di completion può trasportare l'output del callback (`selectedCompletionOutput`
è un'osservazione unit-level), ma non va copiato nella GET: gli scenari keyless
non rivendicano un payload leggibile via GET. La variante keyed di
`WaiterTimeoutHttpContractTest` conserva il payload perché usa
`Idempotency-Key`; non è il percorso di questi scenari.

Dopo il 408 del waiter, con il trasporto upstream ancora trattenuto, lo stato
live è `running`, non `queued`: `WaiterTimeoutHttpContractTest` asserisce
`mapper.toStatus(record).status() == "running"` per il percorso non offloaded e
`AttemptCoordinator.markRunning` conferma la transizione.

La completion logica non rilascia la capacità fisica.
`AttemptCoordinatorTest.logicalOutcomeDoesNotReleasePhysicalOwnership` osserva
`lease.isReleased() == false` e `capacity.inFlight("fn") == 1` dopo
`outcome.complete`, e `0` solo dopo `drained.complete`;
`waitingRetryCannotReleaseAnUndrainedPhysicalLease` pinna lo stesso confine per
un retry in attesa. Gli scenari callback distinguono quindi
`capacityInFlightAfterLogicalCompletion` (1 con trasporto vivo) da
`capacityInFlightAfterTransportDrain` (0).

`InvocationController.parseDispatchAttempt` usa `Integer.parseInt` senza trim.
`+1` e gli zeri iniziali sono positivi accettati; `2147483647` è accettato;
`2147483648` e il whitespace producono `NumberFormatException` e quindi il
percorso legacy. Il trasporto HTTP può rimuovere whitespace iniziale/finale
prima del controller: per questo le osservazioni su whitespace sono
source-derived e non asserzioni HTTP. `InvocationControllerTest` pinna solo
assente, malformato e non positivo.

### Retry-lifetime e terminal-TTL: fixture unit/clock, non HTTP

`retry-lifetime-boundary` non è un flusso HTTP. `RetryBackoffIntegrationTest`
costruisce direttamente un `InvocationTask` (bypassa `FunctionSpecResolver` e
il registry), usa uno store con `maxLifetime` di un minuto e un clock/ticker
controllati dal test; l'upstream risponde 429 non marcato con `Retry-After:
120`. Con `timeoutMs=30000` e `maxRetries=3`, una registrazione HTTP reale con
`max-lifetime=60s` sarebbe rifiutata da
`FunctionSpecResolver.requireAttemptsFitTheExecutionLifetime`
(`30000 * (3+1) = 120000 >= 60000`), come pinna
`ExecutionLifetimeBudgetHttpTest`. Lo scenario è quindi observations-only:
`httpRegistrationWouldBeRejectedByLifetimeBudget` e le osservazioni di
lifetime/expiry derivano dal fixture unit/clock e dal resolver, non da una
registrazione HTTP inventata. L'uguaglianza `due == now + remaining` non è
"prima della scadenza" (`AttemptCompletion.startsBeforeExpiry`).

`idempotency-terminal-ttl-from-completion` è analogamente observations-only:
`IdempotencyKeyLifetimeTest` lega direttamente la chiave, avanza un ticker
manuale di 29 minuti e chiama `markTerminal`; `ttl=5m` e `maxLifetime=30m`
portano la scadenza terminale a 34m. Una funzione con `timeoutMs=30000` e
`maxRetries=0` non può produrre un tentativo HTTP che completi a 29 minuti;
`IdempotentRetentionContractTest` usa la stessa tecnica factory/clock. Lo
scenario non inventa un workflow HTTP.

### Retry

`maxRetries` conta i tentativi **aggiuntivi**: il default Java 3 significa 4
tentativi totali (tentativo iniziale + 3 retry), come pinnato da
`AttemptCoordinatorTest.retryBudgetCountsAdditionalAttempts`,
`RetryBackoffIntegrationTest.persistentFailureStopsAfterFourAttempts` e
`ExecutionCompletionHandlerTest.completeExecution_afterMaxRetries_completesTheFuture`.
Un risultato è retryable se non è `success` e
`currentTask.attempt() <= maxRetries`.

- Una risposta upstream con `X-NanoFaaS-Function-Status: true` e status valido
  in `[200,599]` è un envelope `success` deciso dalla funzione: non viene
  ritentata. Vale anche per 429 e 500 marcati. Un 429 marcato può conservare
  `Retry-After` come metadato della funzione, ma non è un'istruzione di retry
  della piattaforma.
- Un errore non marcato è retryable. Solo 429 e 503 non marcati possono fornire
  `Retry-After`; un 500 non marcato diventa `502 EXTERNAL_ERROR` e viene
  ritentato con il backoff locale, senza hint. Una connessione rifiutata non ha
  hint.
- Backoff: default iniziale 100 ms, massimo 2 s
  (`nanofaas.retry.initial-backoff`, `nanofaas.retry.max-backoff`), crescita
  esponenziale con cap, equal jitter nella metà superiore della base
  (`lower = base/2`, `width = base - lower`, campione in `[0,1)`, delay
  `lower + width*sample`). Il tempo di eleggibilità è il più tardo tra backoff
  locale e `Retry-After` upstream. Overflow e `Instant.MAX` sono gestiti senza
  wrap; un hint nel passato non accorcia il backoff locale.
- Un retry con due uguale o successiva alla vita residua dell'esecuzione non
  viene schedulato: l'esecuzione conclude con la risposta del tentativo fallito.
  L'uguaglianza non è "prima della scadenza". Un retry già in attesa quando
  vince l'expiry amministrativa conclude `EXECUTION_EXPIRED`; i rifiuti tardivi
  duplicati sono no-op. Un retry rifiutato dalla coda conclude con l'errore del
  tentativo, senza attendere indefinitamente.
- Identità: ogni tentativo conserva `executionId` e input canonico originali;
  `X-Execution-Id` resta stabile e `X-Dispatch-Attempt` incrementa. Il task
  interno di retry azzera la propria `Idempotency-Key`, ma il record conserva il
  binding per la tombstone terminale.
- Ownership fisica: la completion logica non rilascia il lease; solo il drain
  grezzo del trasporto rilascia lease e input fisico. Un nuovo tentativo non può
  riutilizzare quel lease prima del drain precedente; può acquisire un altro
  slot libero della stessa generazione. Il deadline del
  tentativo usa un timer wheel dedicato, non il common pool.
- `FunctionSpecResolver.requireAttemptsFitTheExecutionLifetime` rifiuta una
  funzione se `timeoutMs * (maxRetries + 1) >= max-lifetime`.

Contraddizioni/underdocumentation OpenAPI: il default 3 e la descrizione del
backoff sono presenti; non sono espliciti il no-retry per 429/500 marcati, il
retry del 500 non marcato senza hint e il confine di lifetime. Task 2 deve
allineare OpenAPI e documentazione delle capacità quando implementa.

### Idempotenza

La chiave è composta come `functionName + ":" + key`; una chiave `null` o blank
segue il percorso non-keyed (`isBlank`). Gli stati sono pending, published,
abandoned e terminal, con expiry derivata:

- pending e published: `max-lifetime`;
- terminal: `ttl` a partire da `markTerminal`, cioè dalla completion, non dalla
  pubblicazione.

**Decisione architetturale D11 (correzione di isolamento nel port Rust):**
l'identità è la coppia `(functionName, key)`, senza concatenazione ambigua.
Il sorgente Java usa `":"` come separatore e non vieta i due punti nei nomi:
`("a:b", "c")` e `("a", "b:c")` possono quindi collidere. Rust mantiene le
chiavi distinte, come richiesto dal piano approvato. È una correzione deliberata
del caso di collisione fra funzioni, non una proprietà già presente nel Java.
Nessun confronto del payload, normalizzazione della chiave o modifica agli SDK
viene introdotto. La prova HTTP di questa correzione appartiene al Task 3b.

Comportamenti congelati:

- **Pending key → 409**: un duplicato attende al massimo `spec.timeoutMs`; poi
  `IdempotencyKeyBusyException` viene mappata a 409 con body JSON
  `{"error":"IDEMPOTENCY_KEY_IN_USE","message":...}`. Non autorizza una seconda
  esecuzione.
- **Outcome evitto per byte → 410**: se il binding è terminal ma l'outcome è
  stato evitto per capacità, il replay restituisce 410 con body vuoto e
  `X-Execution-Id` dell'esecuzione completata; non viene rieseguito nulla.
  `GET /v1/executions/{id}` restituisce 404. Vale per sync e async.
- **Saturazione chiavi**: `max-keys` è una prenotazione atomica, separata dal
  budget byte degli outcome. Una nuova chiave a saturazione è rifiutata con 429
  vuoto prima del dispatch; il replay di una chiave già presente (live o
  terminal) resta servibile e non consuma uno slot. La metrica
  `idempotency_key_budget_rejections` è senza label (nessun execution id o
  chiave utente).
- **Fallimento di ammissione**: `createClaimedRecord` rimuove il record, fa
  rollback delle risorse e abbandona il claim; la cancellazione del chiamante
  durante la preparazione fa lo stesso tramite `abandonAdmission`. Un binding
  published-then-abandoned diventa esplicitamente reclaimable; solo quello stato
  è reclamabile. L'assenza di record/outcome non è prova di abbandono. Un
  `markTerminal` tardivo ignora binding pending, unkeyed, abandoned o rebound a
  un'altra esecuzione; la transizione terminale è idempotente.
- **Evizione byte**: l'eviction dell'outcome lascia il binding terminale; il
  replay non ridispatcha.

Contraddizione OpenAPI: 410 e il 429 per budget chiavi sono documentati;
`IDEMPOTENCY_KEY_IN_USE` (409) non lo è — la descrizione 409 di invoke/enqueue
parla solo di `FUNCTION_REMOVAL_PENDING`. Sono due 409 distinti e non vanno
conflati. Task 3 deve aggiornare OpenAPI insieme all'implementazione.

### Catalogo durevole

- Snapshot `FunctionCatalogSnapshot(schemaVersion=1, functions)` ordinato per
  nome; nomi duplicati e spec non valide sono rifiutati. `load` rifiuta uno
  schema sconosciuto e un file illeggibile.
- `save` crea la directory, scrive un file temporaneo `.functions-*.json`,
  applica permessi best-effort 0700/0600, esegue `force(true)`, sostituisce con
  `ATOMIC_MOVE`/`REPLACE_EXISTING`, forza la directory parent e cancella il
  temporaneo. Un errore produce `IllegalStateException` e lascia il catalogo
  precedente; `FunctionController` mappa `IllegalStateException` a 503
  `SERVICE_UNAVAILABLE`. Non si conferma una mutazione non persistita e non si
  chiama il provider prima della durabilità.
- Le mutazioni uguali o già correnti non riscrivono il catalogo e non notificano
  i dipendenti. Un fallimento del provider dopo la persistenza mantiene il
  target desired durevole per la riconciliazione al restart; un fallimento di
  save non conferma e non chiama il provider.
- `FunctionCatalogRestorer` gira prima della readiness: riconcilia ogni funzione
  managed contro il backend esatto registrato, con desired replicas e
  deployment objects; un fallimento degrada solo quella funzione, la mantiene
  nel catalogo di recovery e la ritenta ogni
  `nanofaas.registry.restore-retry-interval`. Dopo la riconciliazione esegue una
  sola `replaceAllAfterRestore` e poi i listener in ordine di nome. Errori dei
  listener o del save finale propagano fuori dall'avvio; il restorer non chiama
  resolve, provision o deprovision.
- Il percorso Java predefinito è `build/nanofaas/functions.json`
  (`nanofaas.registry.path`). Task 4 deve documentare migrazione e mapping prima
  di cambiare il default di startup Rust.

### Inventario della configurazione core

Precedenza di produzione, dalla più alta alla più bassa:

1. argomenti da riga di comando (`--nanofaas...` / proprietà dirette);
2. proprietà di sistema Java (`-D...`);
3. variabili d'ambiente del sistema operativo;
4. `application.yml`;
5. default delle classi di proprietà/record.

Le sorgenti di test possono avere precedenza maggiore nei test, ma non fanno
parte del contratto di produzione. Questa lista a cinque livelli è il
sottoinsieme dichiarato dal contratto, **non** l'intera precedenza di bootstrap
di Spring Boot: Spring Boot supporta anche `SPRING_APPLICATION_JSON`, profili,
import, ecc., e Rust non dichiara di portarli. La forma canonica di una variabile
d'ambiente Spring per una proprietà kebab-case è: maiuscolo, punti → underscore,
trattini rimossi. La mappatura è confermata dalla documentazione ufficiale
Spring Boot,
<https://docs.spring.io/spring-boot/reference/features/external-config.html>;
l'hash locale di `application.yml` non dimostra il binding del framework, la
fonte primaria è la documentazione. Esempi:

| Proprietà | Variabile canonica |
|---|---|
| `nanofaas.retry.initial-backoff` | `NANOFAAS_RETRY_INITIALBACKOFF` |
| `nanofaas.execution-store.max-keys` | `NANOFAAS_EXECUTIONSTORE_MAXKEYS` |
| `nanofaas.invocation-capacity.ingress-body-bytes` | `NANOFAAS_INVOCATIONCAPACITY_INGRESSBODYBYTES` |
| `nanofaas.defaults.max-retries` | `NANOFAAS_DEFAULTS_MAXRETRIES` |
| `server.port` | `SERVER_PORT` |

`application.yml` contiene anche placeholder espliciti:
`NANOFAAS_REGISTRY_PATH`, `NANOFAAS_SCHEDULER_STRATEGY`,
`NANOFAAS_P2P_SHAREFUNCTIONS`, `NANOFAAS_P2P_SHAREIMAGES`,
`NANOFAAS_P2P_SHARERESOURCES`, `LOGGING_CONFIG`. Una proprietà diretta
`nanofaas.*` di precedenza superiore vince sull'intero valore di
`application.yml`; una variabile d'ambiente con lo stesso nome del placeholder
ne fornisce il valore. Le altre chiavi si legano tramite la forma canonica
rilassata.

Default core rilevanti (elenco completo e macchina-verificabile in
`m2-scenarios.json`, sezione `configuration`):

| Gruppo | Default |
|---|---|
| porte | API 8080, management 8081 |
| retry | initial 100 ms, max 2 s |
| registry | path `build/nanofaas/functions.json`, restore-retry 30 s |
| execution-store | ttl 5 m, sync-ttl 30 s, max-lifetime 30 m, max-outcomes 100000, max-keys 100000, max-outcome-bytes 0 (derivato: max-outcomes × 116 byte) |
| invocation-capacity | ingress 1048576 B; executions 4096/512; input canonico 134217728/33554432 B; waiters 8192/1024; max-input-references 64; retained-input depth 32, entries 16384, nodes 65536, bytes/execution 1048576 |
| defaults | timeoutMs 30000, concurrency 4, queueSize 100, maxRetries 3 |
| rate | maxPerSecond 1000000 |
| metrics | profile `basic` (Rust M1: `basic`/`soak`; `advanced` non implementato) |
| http-client | connect 5000 ms, max in-memory 16 MB, max-connections 500, pending-acquire 0→1000, acquire timeout 45000 ms, idle 30000 ms, max-life 0, eviction 5000 ms, inactive dispose 5000 ms, pool inactivity 30000 ms |
| scheduler/deployment | strategy `""`, default-backend `""`, wakeup 30 s/250 ms/5 s (M3/M4) |

### Semantica di `status` e `rustM1`

`status` descrive il contratto Java: `supported` (proprietà letta dal core),
`module-gated` (proprietà di un modulo non compilato nella build core-only),
`unsupported` (nessun equivalente Rust; il valore configurato va diagnosticato)
e `semantic-only` (la chiave Spring non viene letta, ma il comportamento
osservabile è preservato).

`rustM1` descrive solo la mappatura/default dell'implementazione Rust M1, **non**
l'accettazione del nome canonico della proprietà o della variabile d'ambiente:

- `implemented`: comportamento presente in Rust M1 senza leggere la chiave.
- `constant`: una costante/default interno Rust coincide col default, ma la
  proprietà e la sua env non vengono lette.
- `flag`: un flag CLI Rust offre un equivalente, ma la proprietà/env canonica
  non viene letta.
- `not-read`: nessuna implementazione Rust M1 legge la proprietà; la env
  `NANOFAAS_*` è rifiutata dal guard, oppure una env Spring/`SERVER_*`/
  `LOGGING_*` è ignorata.
- `rejected`: Rust M1 rifiuta esplicitamente l'input corrispondente.

Anche quando una costante o un flag Rust esiste, le env canoniche non sono
accettate in M1: `reject_unsupported_environment` rifiuta ogni `NANOFAAS_*`
tranne `NANOFAAS_JAVA_ROOT`; le env Spring, `SERVER_*`, `LOGGING_*`,
`JAVA_TOOL_OPTIONS` e `JDK_JAVA_OPTIONS` sono attualmente **ignorate, non
rifiutate**. Task 5 deve implementare le chiavi riconosciute e diagnosticare
esplicitamente le impostazioni non supportate; le diagnosi "must diagnose" negli
scenari descrivono il requisito pianificato, non un comportamento già presente.

Correzioni Rust M1 registrate rispetto alla bozza:

- Il pool HTTP in uscita Rust non implementa `max-connections=500`, la coda di
  acquisizione (`pending-acquire-*`), `max-life-time`, `eviction-interval`,
  `inactive-pool-dispose-interval` o `pool-inactivity`. Il valore Rust
  `max_connections=1024` è un limite di connessioni **in ingresso** (semaforo
  del server), diverso dal pool in uscita Java. Rust configura solo
  `pool_idle_timeout`, `pool_max_idle_per_host` e un host cache.
- `nanofaas.execution-store.ttl` (5 m) non è implementato: M1 trattiene solo
  outcome sincroni con `sync_outcome_ttl_ms=30 s`.
- `nanofaas.invocation-capacity.max-input-references` non era implementato in
  M1: la validazione Rust contava profondità, entry, nodi e byte, non
  riferimenti. Task 5b3c2 ora lo implementa come cap per esecuzione del
  proprietario di base più i lettori fisici; vedere
  [configuration progress](configuration-progress.md).
- `nanofaas.http-client.max-in-memory-size-mb` è mappato alla costante Rust
  `max_response_body_bytes=16 MiB` (cap sul body upstream), non alla proprietà
  del codec WebClient Java.

Validazioni lette dai sorgenti: `RetryProperties` richiede durate positive e
ordinate; `ExecutionStoreProperties` normalizza ttl/sync-ttl/max-lifetime e
applica `sync-ttl <= ttl`, deriva il budget byte e mantiene `max-keys` separato;
`InvocationCapacityProperties` richiede valori positivi, per-function ≤ global,
`retained-input-max-bytes-per-execution ≤ canonical-input-bytes-per-function` e
ingress ≤ `Integer.MAX_VALUE`; `FunctionCatalogProperties` richiede
restore-retry positivo; `DeploymentWakeUpProperties` richiede durate positive;
`HttpClientProperties` applica default e deriva `pending-acquire-max-count`;
`MetricsProfileConfiguration` accetta `basic`, `advanced`, `soak` e fallisce su
un valore ignoto.

**Spring/JVM non supportati, da diagnosticare esplicitamente (requisito
pianificato):** qualsiasi chiave `spring.*` non elencata come semantica (per
esempio `spring.autoconfigure.exclude`, `spring.profiles.*`, `spring.config.*`,
`spring.main.*`), `server.ssl.*`, `logging.*` (configurazione Spring) e endpoint
management oltre health/prometheus. Opzioni JVM `-X*`, `-XX:*`, `-D*`,
`-agentlib`, `-javaagent`, `-H:*`, `--enable-preview` e variabili JVM
`JAVA_TOOL_OPTIONS`, `_JAVA_OPTIONS`, `JDK_JAVA_OPTIONS` non hanno equivalente
Rust. Attualmente M1 **ignora** queste env Spring/`SERVER_*`/`LOGGING_*`/JVM: non
le rifiuta. Task 5 deve diagnosticarle esplicitamente invece di ignorarle. Unica
eccezione semantica:
`spring.jackson.deserialization.fail-on-unknown-properties: true` non viene
letta come chiave Spring, ma il comportamento (campi sconosciuti → 400
`BAD_REQUEST`) è preservato. Le chiavi `nanofaas.*` dei moduli non compilati
restano module-gated: in M1 le env `NANOFAAS_*` sono rifiutate dal guard, mentre
le env non-`NANOFAAS_*` dei moduli (per esempio `SYNCQUEUE_*`) sono ignorate; il
task del modulo deve diagnosticarle, non attivarle silenziosamente. Lo stato M1
corrente è esplicito: solo flag CLI (`--experimental-in-memory`, `--listen`,
`--management-listen`, `--metrics-profile`, `--dump-config`), rifiuto di
`--catalog-path` e rifiuto di ogni `NANOFAAS_*` tranne `NANOFAAS_JAVA_ROOT`.
Task 5 implementerà le chiavi riconosciute; Task 1 non cambia questo
comportamento.

### Contraddizioni OpenAPI registrate

- La route internal di callback e `X-Dispatch-Attempt` non sono dichiarate in
  `openapi/core.yaml`.
- Il 409 `IDEMPOTENCY_KEY_IN_USE` per una chiave pending non è documentato; il
  409 documentato su invoke/enqueue è `FUNCTION_REMOVAL_PENDING`.
- Il no-retry per risposte marcate 429/500, il retry del 500 non marcato senza
  hint e il confine di lifetime non sono espliciti nella descrizione OpenAPI
  dei retry.
- Il comportamento non specificato di `X-Dispatch-Attempt` assente/blank/
  non valido/non positivo non è documentato.
- `Retry-After` nella risposta 429 OpenAPI descrive l'overload della
  piattaforma; un 429 marcato può trasportarlo come metadato della funzione
  senza che la piattaforma ritenti.

Il 410 con `X-Execution-Id`, il 429 per budget chiavi e la descrizione di
`Idempotency-Key` sono invece coerenti con il codice Java pinnato. Le correzioni
OpenAPI vanno fatte insieme alle implementazioni dei Task 2–5, non in questa
consegna.

### SDK invariati

I file di `sdks/runtime-contract/` sono pinnati nel manifest e non sono stati
modificati. Il README congelato afferma che, attraverso i retry di dispatch,
`X-Execution-Id` resta stabile e `X-Dispatch-Attempt` incrementa, mentre i retry
di consegna del callback ripetono l'attempt corrente invariato; i runtime SDK
non ridispatchano e la decisione di retry appartiene al control plane. Task 5
eseguirà i contratti SDK invariati dove i runtime sono disponibili; un runtime
non disponibile resta una limitazione dichiarata, non un test superato.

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

### M2 Task 2a independent review additions

`InvocationQuotaLifecycleIntegrationTest` and `ExecutionInputResources` distinguish
logical execution quota (released at settlement) from input references and physical
capacity (retained until transport drain). `ExecutionRecord.toOutcome` preserves
statusCode and only the terminal execution ID header for keyless SYNC; zero is the
`Outcome.NO_STATUS` sentinel and becomes null only in the archived status.
`ErrorInfo` permits null code/message fields when the error object is present;
only an absent/null error object on failure receives UNSPECIFIED_ERROR. The Rust
OpenAPI marks those fields nullable to reflect the source behavior, correcting an
omission in the original Java schema. These four additional review sources are
pinned in the manifest (112 sources total); SDKs and original fixtures are unchanged.

A local allocation probe on the pinned Rust toolchain measured 544 bytes for a
single BTreeMap<String,String> node, excluding string buffers. Compact terminal
header retention therefore prices a conservative 1024-byte node allowance plus
entry/string weights; this is a policy estimate, not an RSS measurement.

### M2 Task 2b direct retry review sources

The direct core scheduler bounds outstanding retry jobs at 264 (8 executor
workers plus 256 queue slots in `InvocationEnqueuerAutoConfiguration`). Waiting
jobs hold no dispatch lease. When due, `ExecutorBackedInvocationEnqueuer.run`
tries capacity once; refusal concludes with the triggering attempt's error via
`AttemptCompletion.concludeExhaustedRetry`, without indefinite capacity waiting.

A failed callback can prepare the next attempt while the old transport still
owns its lease. Available additional capacity may permit the next dispatch; the
old lease cannot be recycled early. Each transport response is fenced by its
dispatch attempt. The current prepared attempt also accepts callbacks while
queued, before its HTTP request starts. These are source-derived expectations,
not evidence that Java tests were run locally.

The scheduler, its auto-configuration, its tests and `AttemptOwnership` are
additionally pinned (116 sources total). Independent Rust regressions cover held
transport refusal, two physical attempts with stale completion fencing, queued
callback after caller timeout, an overflowing Retry-After hint, and the default
264-job saturation/reclamation/shutdown boundary. The nine HTTP review tests,
two timing regressions and four private ownership/lifetime regressions now pass
in independent Codex runs after their initial failures were corrected. The
264-job test limits simultaneous TCP arrivals to 32 while retaining all 264
retry jobs: this avoids overflowing the local listener backlog without reducing
the scheduler saturation being tested.

Two additional independent timing regressions reject dividing seconds and
nanoseconds separately when computing half a duration. For example, half of
1 second is 500 milliseconds. Java divides the complete decimal duration;
see the [OpenJDK implementation of Duration.dividedBy](https://cr.openjdk.org/~naoto/JDK-8272999/webrev.00/src/java.base/share/classes/java/time/Duration.java.html).
Rust's standard duration division supplies the equivalent operation. The initial
retry draft failed these regressions; the corrected standard division passes
both independent tests.


### M2 Task 3 acceptance

Idempotency is now implemented and independently accepted; the original Java
fixture expectations are selected for both nonblank and blank key cases.
The 40 frozen fixtures remain unchanged. D10 (lowercase response header keys,
unchanged values and SDKs) and D11 (unambiguous function/key identity) remain
explicit permanent differences. See [idempotency evidence](idempotency-progress.md)
for concurrent replay, pending 409, evicted 410, retained full outcomes,
resource lifecycle and unchanged SDK checks.

## M2 Task 5a — LOCAL accettato

La registrazione LOCAL seleziona ora l’aspettativa Java originale `201` del
corpus immutato. Il dispatch restituisce l’input e ignora endpoint e comando
runtime; catalogo e PATCH conservano il modo al riavvio. Verificati replay
idempotente, status compatto/full, validazione, quote e drain. DEPLOYMENT resta
rifiutato senza provider. Evidenza: [LOCAL](local-progress.md). D10 e D11
restano invariati; nessuna nuova misura di footprint M2 è dichiarata.

## M2 Task 5b1 — header, binding e cold start

Implementati, verificati localmente e accettati dopo revisione indipendente Codex. I valori degli header sono decodificati come Latin-1 (un carattere per
ottetto, come Netty) nel JSON delle caller header, nelle risposte upstream
ammesse, nei control header e nelle nomine `Connection`; l'uscita HTTP segue
`HttpHeadersEncoder` (`c2b`: unità UTF-16 <= U+00FF come byte Latin-1, le
maggiori diventano `?`). I binding Spring `String` uniscono i valori ripetuti con
virgola; `X-Timeout-Ms` usa la conversione `Integer` di Spring (primo valore,
vuoto -> null, rimozione di tutti gli whitespace Java, hex `0x`/`#`, overflow
errore) prima della validazione 1..=300000; l'errore di conversione produce il
body WebFlux `{"error":"BAD_REQUEST","message":"Type mismatch."}`, distinto dal
body di validazione del range. `X-Dispatch-Attempt` resta `Integer.parseInt`
dopo il binding String, quindi `"1,2"` è unspecified.
I metadati cold start sono registrati solo con `coldStart=true`; durata assente o
non parsabile -> 0; `Outcome.NO_INIT=-1` -> null archiviato, mentre 0 e altri
negativi restano; i retry esauriti o ritirati non copiano i metadati cold
dell'attempt fallito. D10 e D11 restano invariati; le fixture congelate non sono
state modificate. Task 5b2 (charset) è implementato e accettato dopo verifica
indipendente; restano 5b3 (configurazione) e 5c (ownership aggregata/misure);
nessuna dichiarazione di M2 completa o di footprint.
Evidenza: [HTTP compatibility](http-compatibility-progress.md).

## D12 — Charset testuali espliciti

Approvato dall’utente il 2026-12-01: il core supporta UTF-8 (default), US-ASCII,
ISO-8859-1, UTF-16, UTF-16LE, UTF-16BE e windows-1252 con gli alias Java
pertinenti. Gli altri charset dichiarati per `text/plain` producono
`EXTERNAL_ERROR` HTTP 502, senza fallback silenzioso. È una differenza permanente
rispetto ai charset estesi Java; gli SDK restano invariati.
[Decisione e prove](../reviews/2026-12-01-text-charset-scope.md).
Implementazione Task 5b2 accettata il 2026-12-01 dopo revisione indipendente
Codex: il decoder riproduce l’oracolo Netty eseguito da 4.503 casi e un charset
dichiarato fuori dai sette produce 502 `EXTERNAL_ERROR` anche su risposte
upstream 429/503; i charset validi conservano status e `Retry-After`.
Evidenza: [text charset](text-charset-progress.md).
