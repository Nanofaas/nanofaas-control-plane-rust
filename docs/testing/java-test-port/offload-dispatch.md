# Offload, dispatch e attribuzione dell’esito

La scheda copre 35 metodi Java di dispatch. L’origine possiede
l’esecuzione locale e l’inoltro. La destinazione possiede l’esito
remoto. Il decoder separa l’HTTP del peer dallo status deciso dalla
funzione e ricava l’identità terminale dall’envelope. I test su
loopback distinguono header effettivi sul filo, header nell’input
della funzione e risultato restituito al chiamante.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `DefaultOffloadGatewayTest.remoteRuntimeRefusalPreservesPlatformEnvelope` | Un rifiuto 429 della piattaforma conserva codice e suggerimento di retry | Portato · `remote_429_preserves_platform_envelope_or_gateway_retry_hint` verifica codice, identità, HTTP 429 e Retry-After del runtime. |
| `DefaultOffloadGatewayTest.remoteNativeAdmissionRefusalRetainsExactStatusAndReason` | Il rifiuto del peer preserva status, attesa e motivo | Portato al confine HTTP · `remote_native_refusal_keeps_live_and_replay_views_distinct` verifica HTTP 429, `Retry-After`, destinazione e motivo con il JSON originale del peer. Il rifiuto conta come un errore gateway. Un risultato del runtime con envelope resta separato anche quando usa lo stesso codice applicativo. |
| `DefaultOffloadGatewayTest.successResponseMapsToSuccessResultAndForwardsHeaders` | L’inoltro consegna il successo, il marker hop, l’identità e gli header ammessi | Equivalente per composizione per routing e output · `eager_offload_reaches_the_remote_function_and_never_relays_an_incoming_hop`, `forwarding_preserves_first_values_and_excludes_transport_headers` e `remote_terminal_identity_comes_only_from_the_envelope`. La prova a processo del waiter verifica un solo tentativo eager e l’assenza di errori gateway dopo l’esito utile. |
| `DefaultOffloadGatewayTest.terminalExecutionIdComesFromRemoteEnvelopeInsteadOfPayloadHeaders` | L’header di identità riproduce il campo di envelope e ignora quello dichiarato nel payload | Portato · `remote_terminal_identity_comes_only_from_the_envelope`. |
| `DefaultOffloadGatewayTest.invalidOrMissingRemoteExecutionIdDoesNotInventTerminalIdentity` | ID assente o invalido non diventa un header terminale | Portato · `remote_terminal_identity_comes_only_from_the_envelope` mantiene l’output anche senza ID valido. |
| `DefaultOffloadGatewayTest.remote404ErrorsWithOffloadFailedAndClearMessage` | Un 404 del peer senza marker produce OFFLOAD_FAILED | Portato per codice e status in `eager_offload_reaches_the_remote_function_and_never_relays_an_incoming_hop`. La prova legge un tentativo eager e un errore gateway. Il messaggio Rust resta generico. |
| `DefaultOffloadGatewayTest.removedGenerationDoesNotRecreateOffloadMetersWhenOldRemoteFails` | Il completamento tardivo non attribuisce metriche a una generazione nuova | Portato · `re_registration_fences_a_late_offload_failure` differisce il 503 del peer, elimina e registra nuovamente la funzione. Il tentativo eager appartiene alla vecchia generazione. Dopo il 503 tardivo entrambe le serie offload restano assenti nella nuova generazione. |
| `DefaultOffloadGatewayTest.lazyMeterRegistryConstructorCleansLegacyOwnersAndMetersAfterEachCall` | Il percorso Java con registry lazy non accumula owner e meter | Specifico del costruttore Java e del suo registry Micrometer. |
| `DefaultOffloadGatewayTest.remote5xxErrorsWithOffloadFailed` | Un 5xx senza esito utilizzabile conclude con errore infrastrutturale remoto | Equivalente · il caso HTTP 502 nella prova eager verifica il codice e la singola richiesta fisica. |
| `DefaultOffloadGatewayTest.unreachableRemoteErrorsWithOffloadFailed` | Un errore di trasporto remoto conclude con OFFLOAD_FAILED | Portato al confine del trasporto · la fixture eager riceve la richiesta e chiude senza risposta. Il test Java esercita una destinazione irraggiungibile. |
| `DefaultOffloadGatewayTest.slowRemoteErrorsWithGatewayTimeoutFlavor` | La scadenza del peer stabilisce un timeout offload | Equivalente · il caso lento della prova eager verifica HTTP 504 e OFFLOAD_TIMEOUT. |
| `DefaultOffloadGatewayTest.empty2xxBodyErrorsWithOffloadFailed` | Senza un envelope utilizzabile il 2xx del peer non vale come successo | Portato · `marked_peer_response_keeps_function_status_and_empty_success_is_a_gateway_failure`. |
| `DefaultOffloadGatewayTest.remoteErrorStatusKeepsRemoteErrorInfo` | Un esito applicativo remoto conserva codice e attribuzione | Equivalente · `cloud_distinguishes_a_marked_function_404_from_an_unregistered_function` verifica errore e ID nel decoder condiviso. |
| `DefaultOffloadGatewayTest.invokeRemote_functionDecidedNon2xx_isNotAnOffloadFailure` | Un 422 deciso dalla funzione è un risultato valido | Portato · la prova del marker verifica status 422 e output confrontandoli con la stessa risposta senza marker. |
| `DefaultOffloadGatewayTest.invokeRemote_functionDecided404_isNotReportedAsNotRegistered` | Un 404 esplicitamente deciso dalla funzione attraversa il gateway | Equivalente per composizione · il 404 marcato conserva lo status e l’ID. Il 422 marcato con successo verifica il ramo che conserva un output. |
| `DefaultOffloadGatewayTest.invokeRemote_2xx_propagatesEnvelopeFields` | Il 2xx del peer conserva output, statusCode e header del risultato | Portato · `remote_terminal_identity_comes_only_from_the_envelope` verifica output, status 201 e Location. |
| `DefaultOffloadGatewayTest.invokeRemote_non2xxWithoutMarker_isStillOffloadFailure` | Lo stesso 422 con envelope di successo, privo di marker, è un errore gateway | Portato · `marked_peer_response_keeps_function_status_and_empty_success_is_a_gateway_failure` verifica HTTP 502 e OFFLOAD_FAILED. |
| `DefaultOffloadGatewayTest.invokeRemote_404WithoutMarker_stillReportsNotRegistered` | Un 404 non marcato non è attribuito alla funzione remota | Equivalente per classificazione · test del decoder e caso unregistered della prova eager. Il messaggio Rust non distingue la descrizione Java di funzione non registrata. |
| `DefaultOffloadGatewayTest.decisions` | Modalità eager, fallback globale, pressione, opt-out e interruttore globale sono indipendenti | Equivalente · `global_target_is_fallback_for_pressure_and_eager_policy`, `pressure_switch_does_not_disable_eager_but_master_switch_disables_both` e `global_target_respects_master_switch_with_pressure_disabled`. |
| `DefaultOffloadGatewayTest.perFunctionTargetAloneActivatesOffload` | Un target della funzione funziona anche senza target globale | Equivalente · `eager_offload_reaches_the_remote_function_and_never_relays_an_incoming_hop`. |
| `DefaultOffloadGatewayTest.invokeRemote_forwardsApplicationHeadersAsRealHttpHeaders` | Gli header applicativi vengono copiati nella richiesta HTTP verso il peer | Equivalente per composizione · `forwarding_preserves_first_values_and_excludes_transport_headers` verifica i byte in uscita e la prova eager ne verifica la ricezione nell’envelope della funzione. |
| `DefaultOffloadGatewayTest.invokeRemote_contentCodingHeadersDescribeTheEnvelopeAndAreNotForwarded` | Gli header di codifica del trasporto originale non descrivono il nuovo envelope | Portato al confine degli header · `forwarding_preserves_first_values_and_excludes_transport_headers` verifica l’esclusione di Content-Encoding, Accept-Encoding ed Expect insieme al controllo positivo applicativo. |
| `DefaultOffloadGatewayTest.invokeRemote_reservedHeadersCannotOverrideGatewayOwnedHeaders` | Gli header del chiamante non sovrascrivono marker, identità e framing del gateway | Portato al confine HTTP · `first_waiter_timeout_does_not_cancel_keyed_remote_dispatch` cattura la richiesta effettiva. Verifica valori unici di hop, trace ID, traceparent e tracestate, inoltro di X-Tenant, framing JSON e Host generati dal trasporto e assenza dell’ID terminale fornito nel payload. |
| `DefaultOffloadGatewayTest.invokeRemote_hopByHopHeadersAreNotForwarded` | Gli header di connessione non attraversano l’inoltro | Portato · la prova del filtro ora include Proxy-Connection, Upgrade, Trailer e TE. La prova a processo verifica anche l’header nominato da Connection. |
| `OffloadHeaderLossE2eTest.applicationHeaderSurvivesAnEagerOffloadHop` | La funzione remota riceve l’header applicativo dopo il hop | Equivalente · `eager_offload_reaches_the_remote_function_and_never_relays_an_incoming_hop`. |
| `OffloadHeaderLossE2eTest.applicationHeaderSurvivesDirectInvocationWithoutOffload` | La stessa funzione riceve l’header applicativo anche in invocazione diretta | Portato · la stessa prova chiama direttamente la destinazione e controlla l’envelope del worker. |
| `OffloadHeaderLossE2eTest.connectionNominatedHeaderDoesNotReachTheRemoteFunction` | Un campo nominato da Connection scompare pur conservando un header applicativo | Portato · la prova a processo verifica assenza sul filo verso il worker e nell’envelope della funzione. |
| `OffloadHopGuardE2eTest.offloadedRequestIsNotReOffloadedAndHeadersAreReconstructed` | Un hop in ingresso non può inoltrare di nuovo e gli header applicativi restano disponibili | Equivalente per composizione · la prova eager osserva una sola richiesta remota e verifica al worker sia gli header applicativi ricostruiti sia lo stesso `X-Trace-Id` HTTP del chiamante. Il controllo hop forza l’esecuzione locale su un nodo con inoltro eager configurato. |
| `OffloadHopGuardE2eTest.withoutTheHopMarkerTheSameCloudFunctionWouldOffload` | Senza il marker la funzione ancora eleggibile usa il proprio target | Equivalente per composizione · la prova eager invoca la stessa funzione configurata prima senza marker e poi con marker, verificando risultati remoti e locali distinti. |
| `OffloadPressureE2eTest.saturatedSyncQueueOffloadsOverflowToTheCloudInstance` | Una coda satura inoltra soltanto l’eccesso e il lavoro già ammesso finisce in locale | Portato per esito e metriche · `sync_depth_offloads_once_while_the_local_lease_and_queue_remain_occupied` e il caso parallelo per stima di attesa verificano un solo tentativo, nessun errore gateway e zero retry. Il test Java completa entrambe le chiamate locali, mentre la fixture Rust lascia scadere il ticket già in coda per verificare anche il limite di attesa. |
| `ReviewOffloadWaiterBudgetTest.firstWaitersBudgetMustNotBecomeTheSharedOffloadDeadline` | La scadenza del primo waiter non diventa il deadline della richiesta condivisa | Portato per l’offload ordinario · `first_waiter_timeout_does_not_cancel_keyed_remote_dispatch` dà 50 ms al primo chiamante, vede 408 e l’esecuzione ancora attiva, poi ottiene il risultato sullo stesso ID con un solo POST remoto. `offload_ready_assignment_crosses_http_once` esercita la sequenza inversa nel percorso one-shot. |
| `OneShotHopGuardE2eTest.terminalCloudHasTrustedIdentityButAnInactiveSellerRejectsNativeGrants` | Il cloud terminale e un seller inattivo hanno esiti e attribuzioni distinti | Portato al confine HTTP · `terminal_cloud_replays_attribution_and_rejects_an_inactive_grant` ripete l’input con grant inattivo e assegnazione cloud. Verifica 429 con `ONE_SHOT_ADMISSION_REJECTED` senza richieste al worker, attribuzione `cloud` sul risultato e sul replay, stesso ID e un solo POST al worker. |
| `OneShotHopGuardE2eTest.handlerErrorAndItsRemoteReplayCarryOnlyPhysicalExecutionAttribution` | L’errore e il replay attribuiscono il nodo solo quando il runtime ha eseguito | Portato al confine HTTP · `offload_managed_errors_preserve_physical_attribution_on_buyer_replay` esercita i quattro casi Java tra buyer e seller, con Engine Docker simulato e un quinto caso per una ricevuta di un’incarnazione precedente. Controlla status, ID buyer e seller, nodo, un solo POST al worker e assenza di fallback cloud. |
| `OneShotHopGuardE2eTest.confirmedOneHopPreservesNodeOnReplayAndDoesNotApplyRateQuotas` | Un grant confermato inoltra una volta e il replay conserva l’attribuzione | Portato al confine buyer–seller · `offload_ready_assignment_crosses_http_once` verifica `seller` su risposta e replay, un solo POST per il primo ID e una seconda invocazione distinta ammessa con lo stesso grant. |
| `ReadinessQuotaContinuityTest.addingAnOutboundReadyGrantKeepsLocalAdmissionAvailable` | Aggiungere un grant outbound non fa sparire la capacità locale del piano | Portato al confine di pubblicazione · `offload_local_admission_survives_publication_of_an_outbound_grant` seleziona il nodo locale prima e dopo il nuovo piano. Una seconda estrazione passa da cloud al seller, confermando che la vista ha letto la pubblicazione aggiornata. |

## Coordinatore e routing HTTP

I 14 metodi di `ReactiveInvocationCoordinatorOffloadTest` sono passati
in Java. Il coordinatore Java sostituisce gateway e consegna al worker
con fixture. Le prove Rust esercitano anche richieste su TCP locale.

| Metodo Java | Invariante ed evidenza Rust |
| --- | --- |
| `ReactiveInvocationCoordinatorOffloadTest.coldForecastOverflowGoesToCloudOnlyAfterLocalAdmissionRefuses` | Equivalente · `offload_sync_queue_pressure_falls_back_before_accepting_a_ticket` e la variante function-queue tengono occupata l’ammissione locale e osservano l’inoltro al cloud per il solo eccesso. |
| `ReactiveInvocationCoordinatorOffloadTest.coldForecastAcceptedLocalWorkDoesNotAlsoRunInCloud` | Equivalente · le stesse prove rilasciano la capacità locale e controllano l’unica richiesta aggiuntiva, destinata al runtime locale. |
| `ReactiveInvocationCoordinatorOffloadTest.plannedRemoteFailurePinsDestinationAndNeverFallsBack` | Portato · i casi del piano cloud causano una disconnessione reale dopo il POST. Invocazione e replay restituiscono lo stesso ID e 502 `OFFLOAD_FAILED`. Una sola richiesta parte verso la destinazione del piano; il runtime locale non riceve richieste ulteriori. |
| `ReactiveInvocationCoordinatorOffloadTest.plannedRemoteTrustedNodeIsRetainedSeparatelyFromFunctionHeaders` | Portato e corretto · `planned_node_attribution_requires_one_matching_transport_header` distingue conferma HTTP, header applicativi e casi senza conferma valida. La [prova buyer–seller](#attribuzione-del-nodo-one-shot) verifica invocazione e replay su loopback. |
| `ReactiveInvocationCoordinatorOffloadTest.plannedInboundLocalNeverUsesPressureOffload` | Equivalente per composizione · le prove di pressione osservano 429 senza un secondo hop. I casi `offload_function_queue_pressure_falls_back_before_accepting_a_ticket` verificano anche il rifiuto di un hop pianificato ammesso sul nodo in transizione. |
| `ReactiveInvocationCoordinatorOffloadTest.eagerPolicyOffloadsAndReturnsRemoteResult` | Equivalente · `eager_offload_reaches_the_remote_function_and_never_relays_an_incoming_hop` verifica payload remoto, target e singolo invio. |
| `ReactiveInvocationCoordinatorOffloadTest.waiterTimeoutOverrideDoesNotChangeTheSharedRemoteBudget` | Portato al confine pubblico · `first_waiter_timeout_does_not_cancel_keyed_remote_dispatch` osserva il timeout del primo waiter mentre il POST rimane attivo e usa la stessa esecuzione per il risultato successivo. |
| `ReactiveInvocationCoordinatorOffloadTest.pressureRejectionOffloadsInsteadOf429` | Equivalente · `sync_depth_offloads_once_while_the_local_lease_and_queue_remain_occupied` verifica la scelta del remoto sotto pressione di profondità. |
| `ReactiveInvocationCoordinatorOffloadTest.estimatedWaitPressureRejectionUsesEstimatedWaitTrigger` | Portato al confine HTTP e Prometheus · `sync_estimated_wait_offloads_once_while_the_local_lease_and_queue_remain_occupied` verifica il solo campione `est_wait`, anche dopo il replay. |
| `ReactiveInvocationCoordinatorOffloadTest.timeoutRejectionPropagatesWithoutTryingOffload` | Equivalente · le prove di pressione verificano che la scadenza del ticket già accettato dia 429 con motivo `timeout` e senza target remoto. |
| `ReactiveInvocationCoordinatorOffloadTest.pressureRejectionPropagatesWhenGatewayDeclines` | Portato · `declined_pressure_offload_retains_the_original_queue_refusal` osserva 429, motivo `depth` e `Retry-After` quando la policy rifiuta l’offload. |
| `ReactiveInvocationCoordinatorOffloadTest.offloadedHopIsNeverReOffloaded` | Equivalente · la prova eager osserva l’esito locale con marker hop e verifica che il contatore remoto resti invariato. |
| `ReactiveInvocationCoordinatorOffloadTest.offloadFailureSurfacesAsOffloadFailedException` | Equivalente al confine pubblico · la prova eager verifica 502 `OFFLOAD_FAILED`, target e un singolo invio per errore remoto o disconnessione. |
| `ReactiveInvocationCoordinatorOffloadTest.offloadGatewayTimeoutKeepsGatewayTimeoutFlavor` | Equivalente al confine pubblico · la prova eager distingue 504 `OFFLOAD_TIMEOUT` da 502 e verifica il target. |

### Attribuzione del nodo one-shot

Il riproduttore aveva osservato `X-NanoFaaS-Execution-Node` assente su
prima risposta e replay con un grant valido. Il sender accetta ora un
solo header HTTP che corrisponde al nodo del piano. L’attribuzione
resta nell’esito terminale e passa al replay attraverso lo stesso
percorso di consegna. L’header applicativo omonimo viene escluso
dall’envelope. La prova dell’offload ordinario verifica che un header
applicativo o del target generico resti privo di attribuzione.

Il successo locale attribuisce il nodo della route selezionata. Sul
nodo originario la conferma remota deve coincidere con il peer previsto
oppure con `cloud` sul percorso cloud. Il test copre anche conferme
assenti, divergenti o multiple e una risposta priva di esito utilizzabile.
Il campo nell’archivio è compilato nei profili one-shot e di gestione
profili. La quota degli esiti contabilizza la stringa quando presente.

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue -p nanofaas-control-plane \
  --lib offload_ready_assignment_crosses_http_once
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue -p nanofaas-control-plane \
  --lib planned_node_attribution_requires_one_matching_transport_header
```

Nel binario offload privo di un planner attivo la stessa validazione
HTTP del percorso one-shot distingue un hop legacy, un’assegnazione
`cloud` e un altro grant nativo. Il caso Rust falliva con HTTP 200
e un POST al worker per il grant inattivo. Il test verifica anche
che un header nativo duplicato dia 400 con `INVALID_ONE_SHOT_METADATA`
prima di consultare l’idempotenza. Il cloud terminale esegue con
l’ammissione locale, blocca un secondo hop e registra l’attribuzione
nell’esito. L’header applicativo del worker non decide il nodo.
Il test usa il binario Rust e un worker EXTERNAL su loopback.
Con planner attivo, la prova distingue 400 per metadati malformati,
429 per un grant respinto dal piano e 503 quando il seller è in
drain. Il rifiuto 429 conserva il motivo del router. Il vecchio
epoch di un vicino ancora attivo conserva l’ammissione locale.

Nella copia del baseline Java:

```sh
./gradlew --no-daemon --offline -PjavaVersion=25 \
  -PcontrolPlaneModules=async-queue,sync-queue,offload \
  :control-plane-modules:offload:test \
  --tests '*OneShotHopGuardE2eTest.terminalCloudHasTrustedIdentityButAnInactiveSellerRejectsNativeGrants'
```

Dalla radice del port Rust:

```sh
cargo build --locked --offline --no-default-features \
  --features offload,async-queue,sync-queue -p nanofaas-control-plane
NANOFAAS_TEST_OFFLOAD_BINARY="${CARGO_TARGET_DIR:-target}/debug/nanofaas-control-plane" \
  cargo test --locked --offline --no-default-features \
  --features offload,async-queue,sync-queue -p nanofaas-control-plane \
  --test offload_eager_process -- --ignored
```

### Errori da una replica gestita

I quattro casi Java sono passati. Il corrispondente test Rust
inizialmente riceveva 502 senza attribuzione anche con una ricevuta
valida. Per un errore HTTP completo e non marcato, il percorso
Docker consulta il probe di readiness tramite la lease del
tentativo. Il probe correla incarnazione, ID e numero del tentativo.
L’osservazione ha un budget separato e conserva la risposta già
decodificata. Una ricevuta `ACTIVE` può provare l’esecuzione. Solo
`RELEASED` permette di liberare lo slot della stessa lease.

Il test simula Engine via socket Unix e runtime su loopback. Un
HTTP 500 torna 502 con l’attribuzione soltanto quando il runtime
conferma l’esecuzione. I casi `UNKNOWN`, incarnazione precedente,
saturazione e arresto escludono l’attribuzione. Le asserzioni
coprono replay, stesso ID, un solo POST e il rifiuto degli header
di esecuzione forniti dall’applicazione. Due varianti HTTP 503
mantengono lo stesso `Retry-After: 2` anche al replay. L’attribuzione
dipende dalla ricevuta correlata e i retry della funzione sono
disabilitati. Un test separato verifica che il decoder del buyer
accetti l’attribuzione soltanto quando
l’header HTTP corrisponde al seller del piano.

La prova integrata riusa la replica gestita della prova terminale.
Un grant già confermato indirizza il buyer verso il seller su HTTP
locale. L’ID nel percorso della ricevuta della replica coincide con
l’ID terminale esposto dal buyer, che conserva il proprio ID al replay.
La prova conta una sola richiesta HTTP al seller e registra un
solo POST al worker, su `/invoke`, senza richieste ai percorsi di fallback.

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue -p nanofaas-control-plane \
  --lib terminal_cloud_errors_require_correlated_execution_evidence_on_replay
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue -p nanofaas-control-plane \
  --lib offload_managed_errors_preserve_physical_attribution_on_buyer_replay
```

### Rifiuto di ammissione remoto

Per un 429 con JSON UTF-8 `ONE_SHOT_ADMISSION_REJECTED` e senza
marker della funzione, il gateway conserva il testo originale del
peer e il primo `Retry-After`. Le risposte ai waiter già collegati
espongono `OFFLOAD_FAILED`, motivo e destinazione. Il replay
dell’esito archiviato conserva motivo, status e attesa nel normale
envelope con ID locale. La destinazione proviene dalla route e il
rifiuto è privo di identità del seller. Un 429 con envelope del
runtime continua a riportare il risultato del runtime.

La prova a processo dell’offload ordinario controlla prima risposta
e replay con un solo POST. Le tre varianti di
`exercise_cloud_fallback` coprono due waiter collegati alla route
one-shot prima del rifiuto, poi un replay con le risposte live
ancora detenute. La cache delle risposte distingue le due forme
usando lo stesso esito.

`offload_ready_assignment_crosses_http_once` ritira il grant
inbound dal piano del seller tenendo attivo il piano del buyer.
Il buyer riceve il rifiuto reale del seller, conserva il motivo
`inbound assignment absent` e serve il replay dalla propria
cronologia. Né il worker né il cloud ricevono una richiesta per
il grant respinto.

Il profilo locale delle prove usa offload ordinario e le due code.
Dalla radice del repository, con un target Cargo sul disco di lavoro.

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue -p nanofaas-control-plane --lib offload_
cargo build --locked --offline --no-default-features \
  --features offload,async-queue,sync-queue -p nanofaas-control-plane
NANOFAAS_TEST_OFFLOAD_BINARY="${CARGO_TARGET_DIR:-$PWD/target}/debug/nanofaas-control-plane" \
  cargo test --locked --offline --no-default-features \
    --features offload,async-queue,sync-queue -p nanofaas-control-plane \
    --test offload_eager_process --test offload_pressure_process -- --ignored
```


## Contatori Prometheus di offload

L’origine registra un tentativo al dispatch remoto con `eager`, `depth`
o `est_wait`. Il replay e il rifiuto della policy lasciano invariato
`nanofaas_offload_total`. Timeout, errori di trasporto, rifiuto nativo
di ammissione e risposta priva di esito utilizzabile incrementano
`nanofaas_offload_failure_total`. Un envelope applicativo valido
rimane un esito utilizzabile anche se contiene il codice `OFFLOAD_FAILED`.

Prometheus emette le serie solo dopo il primo incremento. Le celle
appartengono alla registrazione ammessa. DELETE le rimuove e i completamenti
tardivi lasciano invariata l’eventuale registrazione nuova. Le due serie
sono usate dalle ricette NanoLab per lo smoke eager e per la verifica
di conservazione sotto carico.

```sh
cargo build --locked --no-default-features \
  --features offload,async-queue,sync-queue -p nanofaas-control-plane
NANOFAAS_TEST_OFFLOAD_BINARY="${CARGO_TARGET_DIR:-target}/debug/nanofaas-control-plane" \
  cargo test --locked --no-default-features \
    --features offload,async-queue,sync-queue -p nanofaas-control-plane \
    --test offload_eager_process --test offload_pressure_process -- --ignored
cargo test --locked --no-default-features \
  --features offload,async-queue,sync-queue -p nanofaas-control-plane \
  --test m3_application_counters re_registration_fences_a_late_offload_failure
```
