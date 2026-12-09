# Configurazione e lifecycle del control plane

La suite Java ha eseguito 23 casi da 22 metodi. La variante Caffeine con
due argomenti contribuisce due esecuzioni. Le verifiche dei runtime hint
e dei bean Spring restano legate alla distribuzione Java.

| Metodo Java | Invariante ed evidenza Rust |
| --- | --- |
| `CaffeineRuntimeHintsTest.registersTheVariantsThisControlPlaneActuallyBuilds` | Specifico delle classi Caffeine e dei metadati GraalVM. |
| `CaffeineRuntimeHintsTest.registersEveryGeneratedVariantSoABuilderChangeCannotBreakTheNativeImage` | Specifico delle varianti generate da Caffeine. |
| `CaffeineRuntimeHintsTest.asksForTheFactoryFieldCaffeineLoadsReflectively` | Specifico dell’accesso riflessivo al campo FACTORY. |
| `DispatchDnsCacheTest.theDispatchClientDoesNotCacheDnsAnswers` | Equivalente a livello di sorgente · `http_pool::connect` chiama `tokio::net::lookup_host` per ogni apertura di socket. I socket già aperti sono riutilizzabili. La cache del resolver di sistema resta fuori perimetro e il test Rust del fallback usa una lista di indirizzi controllata. |
| `DispatchResponseTimeoutTest.theDispatchClientLeavesTheResponseTimeoutToEachCall` | Equivalente · il limite della singola funzione governa la future di dispatch. `timeout_and_dispatch_failure_release_the_reader_guard` verifica il timeout di risposta e `pending_acquire_timeout_uses_function_timeout_and_keeps_active_request` quello durante l’acquisizione. |
| `JfrGcMetricsTest.recordsEachVmOperationWithoutCallingItAGcCollection` | Specifico del nome e del conteggio delle operazioni JVM osservate con JFR. |
| `ManagementLoopResourcesTest.theLivenessProbeAnswersOnLoopsOfItsOwn` | Equivalente per l’endpoint · `custom_ports_health_and_graceful_sigterm` verifica liveness su porta separata. Il controllo dei thread Netty dedicati è specifico della configurazione Java. |
| `NettyEpollRuntimeHintsTest.registersTheAarch64EpollLibraryForTheNativeImage` | Specifico delle risorse incluse nel native image GraalVM. |
| `NettyEpollRuntimeHintsTest.theAarch64EpollLibraryIsOnTheRuntimeClasspath` | Specifico della libreria Netty nel classpath JVM. |
| `ReplicaStatusSnapshotConfigurationTest.contextDestructionClosesTheConfiguredOwnerOnceAndReleasesPendingRefreshes` | Equivalente per il teardown del provider Rust · `management_client_composes_watch_with_resource_retries_and_shutdown` chiude il watch posseduto e ferma il recovery. Il wiring del distruttore Spring e la coda di refresh Java sono specifici di quel runtime. |
| `RetryPropertiesTest.bindsDefaultsAndOverrides` | Equivalente · `canonical_duration_normalization_matches_the_java_properties` verifica 100 ms e 2 s. `retry_durations_are_strict_and_ordered` accetta durate esplicite verificandone i valori. |
| `RetryPropertiesTest.invalidDurationsAbortStartup` | Equivalente · `retry_durations_are_strict_and_ordered` e `duration_syntax_and_ranges_fail_closed` rifiutano durata nulla, negativa, invertita o sintatticamente invalida. |
| `OneShotHeaderTest.incompleteNativeMetadataCannotBecomeAnExternalRequest` | Portato al parser one-shot · `incomplete_native_headers_cannot_select_an_original_route` confronta l’ingresso senza marker, classificato originale, con il solo campo versione, rifiutato. |
| `OneShotHeaderTest.cloudMetadataIsTerminalAndLegacyMalformedHopStaysForwarded` | Portato per il gateway ordinario · `cloud_and_legacy_hop_headers_never_select_an_original_route` verifica le classificazioni. La prova eager a due nodi verifica il dispatch locale con metadata cloud o marker legacy malformato e nessun inoltro aggiuntivo. La [prova del cloud terminale](offload-dispatch.md#attribuzione-del-nodo-one-shot) verifica l’attribuzione e il replay. |
| `OneShotHeaderTest.differentlyCasedDuplicateHopFieldsCannotBecomeValidNativeMetadata` | Portato per composizione · il test del parser aggiunge un secondo marker con grafia diversa e lo rifiuta. La prova di processo invia un campo nativo duplicato e verifica 400 con `INVALID_ONE_SHOT_METADATA` anche con una chiave di replay già presente. |
| `InvocationHotPathPerfTest.repeatedIdempotentReplay_doesNotAllocateNewExecutionRecords` | Equivalente per il riuso e l’assenza di un secondo dispatch · `exact_key_capacity_serves_replays_at_saturation` verifica stesso ID, stesso esito e la stessa occupazione delle chiavi. Il contatore delle pubblicazioni speculative dello store iniettato da Java è un’asserzione interna al fixture Java. |
| `DeploymentWakeUpRemovalRollbackTest.failedRemovalBeforeCapacityListenerKeepsOriginalGenerationServiceableAndBounded` | Portato al confine della DELETE prima del commit · `verify_http_dispatch` nel test nativo containerd inietta un guasto di salvataggio prima del rename. Il task conserva PID e stato, il registro conserva la generazione e lo slot detenuto continua a bloccare un secondo lease. Dopo il rilascio, l’API serve una nuova invocazione con la stessa generazione. Il punto di errore Rust è la persistenza dell’intento, quello Java il listener prima del ritiro della capacità. |
| `ExecutionIdTest.executionIdsAreValidV4UuidsAndUnique` | Portato · `uuid_shape_is_version_four` verifica caratteri, separatori, versione, variante e unicità di 10.000 ID generati. |
| `QueuedAllocationTransitionTest.acceptedLocalWorkExecutesOnceWithTheCurrentAllocation` | Equivalente al confine del dispatch · `docker_one_shot_queued_invocations_follow_the_shrunk_allocation` accoda lavoro prima di ridurre l’allocazione e verifica una consegna per ticket alla sola replica superstite. Il provider usa l’Engine simulato con runtime su loopback. |
| `SyncQueueDefaultsConfigurationTest.registersFallbackQueueBeans` | Specifico del bean no-op. `sync_defaults_follow_the_registered_strategy_set` verifica i default e la strategia del binario con la feature. |
| `SyncQueueDefaultsConfigurationTest.doesNotOverrideExplicitGateway` | Specifico della precedenza dei bean Spring. La composizione Cargo seleziona il gateway Rust, senza iniezione dinamica. |
| `SyncQueueDefaultsConfigurationTest.explicitRuntimeDefaultsAndConfigSourceTakePrecedenceOverFallbacks` | Equivalente per i valori di avvio · `sync_settings_accept_signed_and_zero_durations_and_name_invalid_ints` verifica valori espliciti. La configurazione dinamica Java di questo namespace ha un [riproduttore Rust già tracciato](runtime-config.md). |

## Riproduzione delle prove aggiunte

```sh
# Java, dalla copia di riferimento con JDK 25
./gradlew --no-daemon --offline -PjavaVersion=25 \
  -PcontrolPlaneModules=async-queue,sync-queue,runtime-config,offload :control-plane:test \
  --tests '*CaffeineRuntimeHintsTest' --tests '*DispatchDnsCacheTest' \
  --tests '*DispatchResponseTimeoutTest' --tests '*JfrGcMetricsTest' \
  --tests '*ManagementLoopResourcesTest' --tests '*NettyEpollRuntimeHintsTest' \
  --tests '*ReplicaStatusSnapshotConfigurationTest' --tests '*RetryPropertiesTest' \
  --tests '*OneShotHeaderTest' --tests '*InvocationHotPathPerfTest' \
  --tests '*DeploymentWakeUpRemovalRollbackTest' --tests '*ExecutionIdTest' \
  --tests '*QueuedAllocationTransitionTest' --tests '*SyncQueueDefaultsConfigurationTest'

# Rust, dalla radice del port
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue -p nanofaas-control-plane \
  --lib headers_
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --lib uuid_shape_is_version_four
```

Il [profilo di processo offload](offload-dispatch.md#coordinatore-e-routing-http)
esegue anche le prove eager con i marker cloud e legacy.
