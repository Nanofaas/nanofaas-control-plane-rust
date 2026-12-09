# Regressioni HTTP, quote e rimozione pendente

Il gruppo comprende 23 metodi Java e 26 esecuzioni. Le quattro fixture
di `IssueCoverageTest.issueFileExists` contano come un metodo. Le
calibrazioni P07 verificano ammissione, replay e rilascio delle quote.
Gradle e il parser degli import Spring sono specifici della build Java.

| Metodo Java | Invariante ed evidenza Rust |
| --- | --- |
| `InvocationQuotaHttpTest.syncExecutionSaturationReturnsTheStableQuotaError` | Portato · `async_quota_refusal_uses_the_core_quota_body` occupa due slot via `:enqueue` e verifica il rifiuto di `:invoke`, il corpo di quota, `Retry-After: 1` e la proprietà invariata degli slot. |
| `InvocationQuotaHttpTest.asyncExecutionSaturationReturnsTheStableQuotaError` | Portato · lo stesso test verifica il rifiuto di `:enqueue` a occupazione uguale, poi rilascia e conta esattamente due dispatch. |
| `InvocationQuotaHttpTest.asyncCanonicalInputSaturationReturnsTheStableQuotaError` | Portato · un primo ticket riserva input. Il secondo input, da 400 caratteri, viene rifiutato per la quota aggregata. Il test confronta l’intero snapshot prima e dopo il rifiuto e aspetta il drain. |
| `InvocationQuotaHttpTest.pendingReplayWaiterSaturationReturnsTheStableQuotaErrorWithoutNewExecution` | Portato · `waiter_quota_failure_abandons_the_claim` verifica lo stesso rifiuto per un replay su chiave viva e per una nuova chiave, con messaggio, header e proprietà invariate. Dopo il rilascio il replay recupera l’esecuzione originale. |
| `PendingRemovalInvocationApiTest.invokeOnAFunctionInPendingRemovalReturns409OverHttp` | Equivalente al confine del router · `api_partial_delete_blocks_patch_and_invocation_until_delete_retry` ottiene un errore parziale dal provider e verifica 409, risorsa rimasta e istruzione per ripetere DELETE. Il router Axum riceve richieste in-process. Il provider usa un server Kubernetes simulato su loopback. |
| `PendingRemovalInvocationApiTest.enqueueOnAFunctionInPendingRemovalReturns409OverHttp` | Portato · lo stesso test esercita `:enqueue` nel core e con `async-queue`. Il 409 precede la scelta del modulo e la ripetizione del DELETE libera il nome. |
| `ControlPlaneApiTest.issue006_rateLimitAndRouting` | Equivalente · `rate_change_reaches_invocation_and_admin_metrics` osserva 429 a quota zero e 200 dopo aver modificato il limite via HTTP. |
| `ControlPlaneApiTest.issue007_idempotencyReturnsSameExecutionId` | Equivalente · `local_keyed_replay_keeps_one_outcome_and_original_output` verifica lo stesso ID e l’esito originale anche quando cambia il payload. |
| `ControlPlaneApiTest.issue009_schedulerCompletesLocalInvocation` | Equivalente · `local_keyless_status_is_compact_and_drains` controlla che l’ID restituito da LOCAL abbia stato `success` su `GET /v1/executions/{id}`. |
| `ControlPlaneApiTest.issue013_syncWaitReturnsOutput` | Equivalente · lo stesso test verifica 200, stato di successo e output dell’invocazione sincrona. |
| `ControlPlaneApiTest.issue017_prometheusMetricsExposed` | Equivalente al confine Prometheus · `application_zero_timeout_remove_and_reregister` verifica il contatore `function_dispatch_total` dopo il dispatch e a esecuzione conclusa. |
| `ControlPlaneApiTest.issue018_healthEndpointIsUp` | Equivalente · `custom_ports_health_and_graceful_sigterm` verifica lo stato `UP` sulla porta di management del processo. |
| `ControlPlaneApplicationMainTest.main_delegatesToSpringApplicationRun` | Specifico dell’entry point Spring. `persistent_mode_starts_without_the_experimental_flag` verifica l’avvio del binario Rust e il catalogo predefinito. |
| `ControlPlaneAutoConfigurationImportsTest.selectedModulesPublishSpringBootAutoConfigurations` | Specifico dei bean Spring. La composizione Rust è descritta in [tooling di build](build-tooling.md) e nel [controllo delle dipendenze](../../architecture/README.md). Il riferimento Java eseguito qui con `none` ha una lista di import attesi vuota. |
| `IssueCoverageTest.issue001_structureExists` | Specifico delle directory del monorepo Java. Cargo verifica la struttura del workspace Rust nella build di ciascuna suite. |
| `IssueCoverageTest.issue002_buildConfigExists` | Specifico dei file Gradle. [Tooling di build](build-tooling.md) documenta Cargo e le composizioni selezionabili. |
| `IssueCoverageTest.issue003_dockerfilesExist` | Specifico dei percorsi dei Dockerfile Java. [Composizione Rust](../composition-progress.md) documenta bundle e ricetta Docker. |
| `IssueCoverageTest.issue004_k8sManifestsExist` | Specifico dei manifest di installazione del monorepo Java. Le [prove del provider](kubernetes-provider.md) verificano le risorse che il port produce. |
| `IssueCoverageTest.issueFileExists` | Specifico dei percorsi dei documenti Java. OpenAPI è verificato tramite [test del contratto pubblico](control-plane-api.md). |
| `RejectionExceptionsTest.rejectionsCarryNoStackTrace` | Specifico delle eccezioni Java. Il rifiuto Rust è rappresentato da un valore di ritorno tipizzato. |
| `RejectionExceptionsTest.theSyncRejectionStillCarriesWhatTheResponseNeeds` | Equivalente per il contratto · `estimated_wait_refusal_uses_the_shared_estimator` verifica il 429 con motivo `est_wait` e il valore configurato di `Retry-After`. |
| `P07ConfiguredHttpCalibrationTest.t1CoreOnlySyncUnkeyedThroughConfiguredHttpRuntime` | Portato per ammissione e drain · `repeated_local_invocations_return_every_ownership_slot_to_zero` esegue 100 richieste di warm-up e 1.000 invocazioni senza chiave sul core, poi verifica il rilascio delle quote. `defaults_match_the_canonical_properties` verifica i valori di partenza. |
| `P07ConfiguredHttpCalibrationTest.t2AsyncKeyedShapesThroughConfiguredQueueHttpRuntime` | Portato per ammissione e drain · `default_async_input_quota_bounds_keyed_http_batches_and_drains` usa le quattro forme Java, 100 richieste per forma e un upstream HTTP controllato. Verifica che il solo lotto grande incontri la quota input, che ogni richiesta ammessa abbia un dispatch, che il drain si completi e che il replay non avvii altro lavoro. |

Java T1 ha ammesso tutte le 1.000 richieste. Java T2 ha ammesso
100 richieste per ciascuna delle prime tre forme e 63 del lotto da
512 KiB, con 37 rifiuti per quota input. Rust ha prodotto gli stessi
conteggi. Il replay del lotto grande ha risposto 410 in entrambi i
runtime dopo la rimozione dell’esito dall’archivio. I contatori di
esecuzioni, byte, waiter e record vivi sono tornati a zero. Il test JVM registra
latenza e byte allocati come misure descrittive. Il test Rust verifica
gli invarianti funzionali. I benchmark del port sono in
[qualità e misure](../quality-review.md).

## Riproduzione

Con JDK 25 sulla copia Java fissata nell’inventario.

```sh
./gradlew --no-daemon --offline -PjavaVersion=25 -PcontrolPlaneModules=async-queue \
  :control-plane:test --tests '*InvocationQuotaHttpTest' --tests '*PendingRemovalInvocationApiTest' \
  --tests '*P07ConfiguredHttpCalibrationTest.t2AsyncKeyedShapesThroughConfiguredQueueHttpRuntime'
./gradlew --no-daemon --offline -PjavaVersion=25 -PcontrolPlaneModules=none \
  :control-plane:test --tests '*ControlPlaneApiTest' --tests '*IssueCoverageTest' \
  --tests '*RejectionExceptionsTest' --tests '*ControlPlaneApplicationMainTest' \
  --tests '*ControlPlaneAutoConfigurationImportsTest' \
  --tests '*P07ConfiguredHttpCalibrationTest.t1CoreOnlySyncUnkeyedThroughConfiguredHttpRuntime'
```

Dalla radice del port Rust.

```sh
cargo test --locked --offline --no-default-features --features async-queue \
  -p nanofaas-control-plane --test m3_async_queue
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --test idempotency waiter_quota_failure_abandons_the_claim
for profile in '' async-queue; do
  cargo test --locked --offline --no-default-features --features "$profile" \
    -p nanofaas-control-plane --lib api_partial_delete_blocks_patch_and_invocation_until_delete_retry || exit
done
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --test local_dispatch --test process_lifecycle --test m3_application_counters
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --lib defaults_match_the_canonical_properties
cargo test --locked --offline --no-default-features --features runtime-config \
  -p nanofaas-control-plane --test runtime_config rate_change_reaches_invocation_and_admin_metrics
cargo test --locked --offline --no-default-features --features sync-queue \
  -p nanofaas-control-plane --test m3_sync_queue estimated_wait_refusal_uses_the_shared_estimator
```
