# Scheduler, API e composizione del control plane

Le due suite Java coprono 25 metodi. La composizione con entrambe le
code e runtime-config ha eseguito 23 casi. Il core ha eseguito i due casi
che richiedono l’assenza del modulo asincrono. Nessun errore o skip.
I test di cambio strategia usano endpoint HTTP reali. Le prove Rust
riusano il catalogo, il worker runtime-config e lo scheduler e tengono
in sospeso il primo upstream su loopback durante entrambi i cambi.

| Metodo Java | Invariante ed evidenza Rust |
| --- | --- |
| `AdmissionStrategyIndependenceApiTest.switchingStrategyAloneLeavesSyncAdmissionContractUnchanged` | Portato · `scheduler_switch_leaves_public_admission_profiles_unchanged` osserva il cambio attivo, `:enqueue` 501 e `:invoke` 429 con `Retry-After` e motivo `est_wait`, in entrambe le direzioni. |
| `AsyncCapabilityStrategyIndependenceApiTest.asyncCapabilityStaysAsyncAcrossASwitchToSharedQueue` | Portato · lo stesso test verifica 202 e l’esito interrogabile prima e dopo ciascun cambio con l’ammissione asincrona configurata. |
| `CoreOnlyApiTest.disabledInvocationEnqueuerReportsUnavailable` | Specifico dell’interfaccia Java. Il core Rust esercita il confine pubblico nel caso `enqueue-without-async-queue`. |
| `CoreOnlyApiTest.asyncEnqueueReturns501WhenAsyncQueueModuleIsNotLoaded` | Equivalente · il fixture `enqueue-without-async-queue` in `m1_fixture_cases_pass` verifica il 501. |
| `EngineWorkloadMetricsTest.publishesExactlyOneWorkloadMetricsSourceAndBinderWhenAQueueModuleIsPresent` | Specifico dei bean Java. `soak_queue_gauges_include_effective_concurrency` verifica le serie pubbliche e la loro origine nello stato condiviso Rust. |
| `EngineWorkloadMetricsTest.schedulerActiveGaugesAreBoundedByTheBuiltInStrategiesAndReflectTheActiveOne` | Portato · `scheduler_switch_preserves_pending_invocation_and_dispatches_it_once` controlla due sole serie e il valore 1 solo sulla strategia attiva. |
| `EngineWorkloadMetricsTest.aSwitchNeverDuplicatesThePendingPopulationAndRecordsExactlyOneOutcome` | Portato · lo stesso test mantiene un ticket in attesa, controlla il contatore committed dopo ogni cambio e verifica un solo dispatch del ticket. |
| `SchedulerCompositionTest.composesExactlyOneEngineControlAndRetryScheduler` | Specifico del wiring Spring. Rust usa un solo `QueueRuntime` in `AppState` e le prove `scheduler_switch_preserves_pending_invocation_and_dispatches_it_once` e `estimated_wait_refusal_uses_the_shared_estimator` esercitano il percorso. |
| `SchedulerCompositionTest.publishesExactlyOneWorkloadCapacityControllerWhenAQueueModuleIsPresent` | Specifico del bean Java. Le serie della capacità effettiva arrivano allo scrape nella prova `soak_queue_gauges_include_effective_concurrency`. |
| `SchedulerCompositionTest.theRetiredPerModuleSchedulerClassesAreGoneAndPublishNoBeans` | Specifico delle classi e dei bean Java ritirati. Lo scheduler Rust espone le strategie della composizione Cargo attraverso `available`. |
| `SchedulerCompositionTest.hasAtMostOneSchedulingSmartLifecycle` | Specifico della lifecycle Spring. `worker_switch_stress_is_bounded_and_leaves_no_duplicate_dispatch` esercita il worker Rust. |
| `SchedulerStrategyConfigurationTest.theArtifactPublishesTheIdsItWasBuiltWithAndTheRestartPersistence` | Portato · `scheduler_switches_both_ways_and_null_is_a_validation_failure` verifica i due ID in ordine e `persistence: restart` al confine HTTP. |
| `SchedulerStrategyConfigurationTest.theEnvironmentVariableSelectsTheStartingStrategy` | Portato al parser · `unsupported_inputs_are_diagnosed_and_generic_tool_environment_is_ignored` verifica il valore canonico `shared-queue`. L’API verifica separatamente la selezione iniziale dell’artefatto. |
| `SchedulerStrategyConfigurationTest.anIdNoStrategyProvidesIsRefusedWith422AndLeavesTheSelectionAlone` | Equivalente · `scheduler_switches_both_ways_and_null_is_a_validation_failure` verifica il 422 e lo snapshot invariato. |
| `SchedulerStrategyConfigurationTest.aCommittedSwitchDoesNotSurviveARestart` | Equivalente · lo stesso test riavvia `AppState` e osserva la revisione zero e lo scheduler iniziale. |
| `SchedulerStrategyConfigurationTest.anUnknownStrategyIdPreventsStartup` | Equivalente · `unsupported_inputs_are_diagnosed_and_generic_tool_environment_is_ignored` verifica il rifiuto all’avvio. |
| `SchedulerStrategyConfigurationTest.aMinimalArtifactPublishesOnlyTheIdsItActuallyHas` | Portato · `scheduler_publishes_only_the_strategy_of_a_single_queue_artifact` verifica entrambi gli artefatti mono-coda. |
| `SchedulerSwitchContractGateTest.theModuleSelectionPropertyIsStillPublishedToTheTestsThatGateOnIt` | Specifico del gate Gradle. Le fixture Rust usano le feature Cargo dichiarate dai test e dalla matrice di composizione. |
| `SchedulerSwitchContractGateTest.everySwitchContractClassIsStillGatedOnThatSamePropertyName` | Specifico dell’annotazione Java. I test Rust a doppio cambio sono compilati solo con entrambe le code. |
| `SchedulerSwitchHttpTest.enqueuedWorkKeepsItsIdsAndItsResultsAcrossBothDirections` | Portato · `scheduler_switch_preserves_async_tickets_in_both_directions` usa un lotto nuovo di tre ticket per direzione. Prima e dopo ogni cambio controlla gli stessi ID su HTTP, uno in esecuzione e due in coda. Al rilascio verifica tre dispatch, il payload abbinato a ciascun ID e nessun duplicato. |
| `SchedulerSwitchHttpTest.blockedSyncWaitersKeepTheirResultsAcrossBothDirections` | Portato · `scheduler_switch_preserves_independent_sync_waiters_in_both_directions` usa un lotto nuovo di tre chiamate per direzione. Prima del cambio verifica due richieste in coda e tre waiter. Dopo il rilascio verifica tre dispatch, ID distinti e il payload di ciascun chiamante. |
| `SchedulerSwitchHttpTest.pollingAndASharedKeyStillNameTheSameExecutionAfterTheSwitch` | Portato · lo stesso test esercita polling, replay con input diverso e waiter sincrono per lo stesso ID. L’upstream riceve l’input originale una sola volta. |
| `LegacySyncProfileSchedulerSwitchHttpTest.asyncStaysUnavailableWhenTheStrategyChangesToPerFunction` | Portato · `scheduler_switch_leaves_public_admission_profiles_unchanged` verifica `:enqueue` 501 dopo l’inversione. |
| `SchedulerSwitchInvocationEquivalenceTest.syncWaiterAndAsyncPollingObserveTheSameResultAcrossTwoStrategySwitches` | Portato al confine HTTP · `scheduler_switch_preserves_pending_invocation_and_dispatches_it_once` confronta esito e ID del waiter, del polling e del replay e osserva due cambi effettivi. |
| `SyncQueueBackpressureApiTest.syncInvokeReturns429WithRetryAfter` | Equivalente · `estimated_wait_refusal_uses_the_shared_estimator` verifica 429, `Retry-After: 2` e motivo `est_wait`. |

## Riproduzione Java

Eseguire con JDK 25 dalla copia Java fissata nell’inventario.

```sh
./gradlew --no-daemon --offline -PjavaVersion=25 \
  -PcontrolPlaneModules=async-queue,sync-queue,runtime-config :control-plane:test \
  --tests '*AdmissionStrategyIndependenceApiTest' \
  --tests '*AsyncCapabilityStrategyIndependenceApiTest' \
  --tests '*EngineWorkloadMetricsTest' --tests '*SchedulerCompositionTest' \
  --tests '*SchedulerStrategyConfigurationTest' --tests '*SchedulerSwitchContractGateTest' \
  --tests '*SchedulerSwitchHttpTest' --tests '*LegacySyncProfileSchedulerSwitchHttpTest' \
  --tests '*SchedulerSwitchInvocationEquivalenceTest' --tests '*SyncQueueBackpressureApiTest'
./gradlew --no-daemon --offline -PjavaVersion=25 -PcontrolPlaneModules=none \
  :control-plane:test --tests '*CoreOnlyApiTest'
```

## Riproduzione Rust

```sh
cargo test --locked --offline --no-default-features \
  --features runtime-config,async-queue,sync-queue -p nanofaas-control-plane \
  --test runtime_config --test m3_queue_metrics
cargo test --locked --offline --no-default-features \
  --features runtime-config,async-queue,sync-queue -p nanofaas-control-plane \
  --lib unsupported_inputs_are_diagnosed_and_generic_tool_environment_is_ignored
for case in switching_both_directions_preserves_ready_delayed_and_equal_deadline_order \
            worker_switch_stress_is_bounded_and_leaves_no_duplicate_dispatch; do
  cargo test --locked --offline --no-default-features \
    --features runtime-config,async-queue,sync-queue -p nanofaas-control-plane \
    --lib "$case" || exit
done
for module in async-queue sync-queue; do
  cargo test --locked --offline --no-default-features \
    --features "runtime-config,$module" -p nanofaas-control-plane \
    --test runtime_config scheduler_publishes_only_the_strategy_of_a_single_queue_artifact || exit
done
cargo test --locked --offline --no-default-features --features runtime-config \
  -p nanofaas-control-plane --test runtime_config scheduler_namespace_needs_a_built_queue
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --test external_contract
cargo test --locked --offline --no-default-features --features sync-queue \
  -p nanofaas-control-plane --test m3_sync_queue estimated_wait_refusal_uses_the_shared_estimator
```

## Evidenza locale Rust

Prove loopback del 13 dicembre 2026 su `aarch64-apple-darwin` con Rust
1.100.1. La base `124cbcaf` ha riprodotto reset HTTP durante alcune GET.
Le fixture corrette in `3c5d827` omettono il corpo JSON nelle GET di
runtime-config e inviano le altre richieste di test in un unico buffer.

| Composizione | Prova | Risultato |
| --- | --- | --- |
| P4, core | `external_contract::m1_fixture_cases_pass` | 1 caso, compreso il rifiuto 501 dell’enqueue senza async |
| P4, solo runtime-config | `scheduler_namespace_needs_a_built_queue` | 1 caso, namespace assente con 404 |
| P4, runtime-config e una coda | `scheduler_publishes_only_the_strategy_of_a_single_queue_artifact` | 1 caso per coda, solo `per-function` o solo `shared-queue` |
| P5, entrambe le code e runtime-config | `m3_async_queue`, `m3_sync_queue`, `runtime_config` | 25, 16 e 10 casi superati |

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features --features async-queue,sync-queue,runtime-config --test runtime_config --test m3_async_queue --test m3_sync_queue -- --test-threads=1
```

Le cinque prove `scheduler_` di `runtime_config` hanno superato anche cinque
ripetizioni consecutive. Coprono le due direzioni di cambio, richieste
incomplete (400), conflitti di revisione (409), strategia nulla o sconosciuta
(422), ammissione, attese sync, ticket async e invio singolo del lavoro pendente.

A confronto, Java `43807934` ha superato i due casi di `CoreOnlyApiTest`
nel profilo core. La composizione con entrambe le code ha superato
`SchedulerCompositionTest` (4), `SchedulerSwitchHttpTest` (3),
`SchedulerSwitchInvocationEquivalenceTest` (1), `EngineWorkloadMetricsTest` (3)
e i due test di indipendenza della strategia. La matrice sopra descrive le
differenze fra verifiche di componenti e prove sul contratto HTTP.

## Osservazione della coda

Le nuove build usano la categoria `it.unimib.datai.nanofaas.scheduler.QueueObservation`
con osservazione disattivata per impostazione predefinita. In Rust impostare
`NANOFAAS_QUEUE_OBSERVATION=true` oppure `--nanofaas.queue-observation=true`.
Il flag prevale sulla variabile di ambiente. Gli eventi sono emessi a INFO anche
con livello generale WARN. Il tempo QUEUED è campionato dopo la prenotazione,
prima del rilascio del lock. I tempi del ticket e le decisioni di scheduling
rimangono invariati. Accoppiare gli eventi per processo, esecuzione e tentativo
e usare i tempi monotoni anche se DISPATCH appare per primo nel log.

Le serie storiche `it.unimib.datai.nanofaas.execution.QueueObservation` includono
un intervallo diverso. Per confrontare le nuove build ripetere la calibrazione.
