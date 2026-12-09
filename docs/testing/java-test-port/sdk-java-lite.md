# Test SDK Java Lite

L’inventario elenca 74 metodi annotati. Ogni metodo continua
a essere eseguito dalla suite SDK originale. Le righe collegano la
copertura Rust solo dove il comportamento attraversa il control plane.
I [probe locali](../sdk-compatibility-progress.md) avviano il runtime
originale, un proxy per il retry e il control plane Rust.

| Metodo Java | Verifica al confine del port |
| --- | --- |
| `NanofaasRuntimeOwnershipTest.concurrentStopCannotPassAnUnpublishedShutdownHook` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.shutdownHookRegistrationFailureCleansAlreadyOwnedResources` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.stopClosesTheRuntimeOwnedServerExecutorAndItsControlledThread` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.repeatedStartStopAndDoubleStopReleaseOnlyOwnedThreadsAndSockets` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.stopLeavesAnInjectedServerExecutorOpen` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.bindFailureClosesResourcesCreatedBeforeTheServer` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.partialBuildFailureClosesTheAlreadyCreatedCallbackClient` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.stopCancelsAnActiveHandlerAndWaitsForItsPhysicalExit` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.stopIsBoundedWhenAnActiveHandlerIgnoresInterruption` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.stopPreservesTheCallingThreadsInterruptStatus` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.stopReleasesTheBlockingStartCaller` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeOwnershipTest.interruptingTheBlockingStartCallerStopsOwnedResourcesAndPreservesInterrupt` | Suite SDK · Avvio, arresto e ownership di risorse del runtime Lite. |
| `NanofaasRuntimeTest.startAndStop` | Suite SDK · Contratto del builder e ciclo di vita del runtime Lite. |
| `NanofaasRuntimeTest.builderRequiresHandler` | Suite SDK · Contratto del builder e ciclo di vita del runtime Lite. |
| `sdks/java-lite/SaturationAdapterMutationTest.rejectsSelfConsistentCorpusMutations` | Suite SDK · Oracle e misure dei proprietari delle risorse nello SDK. |
| `sdks/java-lite/SaturationRuntimeObservationTest.outputCounterObservesRealOutputBeforeDraining` | Suite SDK · Oracle e misure dei proprietari delle risorse nello SDK. |
| `sdks/java-lite/SharedSaturationWireCorpusTest.executesSharedScenariosAgainstRuntimeOwners` | Contratto condiviso nel corpus originale. Il probe a processo verifica retry e replay per i casi elencati sotto. La matrice completa di saturazione e failure resta a carico dei runner SDK. |
| `CallbackClientBoundedSerializationTest.directCallbackSerializationAbortsCustomValuesAtThePayloadCap` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackClientDeadlineTest.boundedAttemptsEachHaveTheConfiguredDeadline` | Suite SDK · Deadline del client callback del runtime. |
| `CallbackClientInterruptionTest.interruptionDuringSendIsPreservedAndNeverRetried` | Suite SDK · Interruzione del client callback del runtime. |
| `CallbackClientInterruptionTest.interruptionDuringRetryDelayIsPreservedAndStopsRetries` | Suite SDK · Interruzione del client callback del runtime. |
| `CallbackClientOwnershipTest.closeTerminatesTheHttpClientCreatedByTheCallbackClient` | Suite SDK · Ownership del client HTTP del runtime. |
| `CallbackClientOwnershipTest.closeDoesNotTerminateAnInjectedHttpClient` | Suite SDK · Ownership del client HTTP del runtime. |
| `CallbackClientTest.successfulCallback` | Wire e SDK reale · callback correlato, esito archiviato, tentativo 2 e replay senza nuovo invio. |
| `CallbackClientTest.retryOnFailure` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.nullCallbackUrlReturnsFalse` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.blankExecutionIdReturnsFalse` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.callbackUrlAlwaysUsesAuthoritativeExecutionId` | Wire e SDK reale · callback correlato, esito archiviato, tentativo 2 e replay senza nuovo invio. |
| `CallbackClientTest.permanent4xxIsNotRetried` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.serializationFailureIsNotRetried` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendsAlreadyBoundedSerializedPayloadWithoutReserializingAnObjectGraph` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `sdks/java-lite/BoundedJsonTest.returnsTheSingleBoundedSerializationForReuse` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `sdks/java-lite/BoundedJsonTest.abortsCustomSerializationAtTheByteLimit` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `InvokeHandlerBodyDeadlineTest.stalledRequestBodyGetsFiniteCanonicalTimeout` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerBodyDeadlineTest.timeoutCleanupDoesNotDrainTheInputOnTheCoordinatorThread` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerCallbackFailureMetricTest.exhaustedCallbackIncrementsBoundedFailureMetricOnce` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerCancellationTest.requestCancellationEmitsCanonicalCallbackAndRetainsPhysicalHandlerOwnership` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerCriticalTest.malformedJsonTransfersReservationUntilPhysicalCallbackExit` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerCriticalTest.callbackQueueRejectionAfterHandlerNeverReturnsSuccess` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerCriticalTest.customOutputIsRejectedBeforeUnlimitedTraversalOrTreeMaterialization` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerEnvelopeTest.envelopeSetsStatusAllowedHeadersAndCallbackEnvelope` | Wire e SDK reale · status scelto dall’handler, header ammessi, callback archiviato e replay. |
| `InvokeHandlerEnvelopeTest.plainValueStaysA200WithoutEnvelopeFields` | Copertura lato server · `marked_http_and_callback_publish_the_same_keyed_result_in_both_orders` e `marked_reply_uses_json_values_regardless_of_media_type`; l’SDK verifica la forma prodotta dal runtime. |
| `InvokeHandlerEnvelopeTest.outOfRangeStatusIsAPlatformError` | Copertura lato server · la [policy degli header](shared-protocol.md#header-e-status-funzione) verifica i campi consumati dal control plane. Il runtime verifica allowlist, segnalazioni e valori invalidi al proprio confine. |
| `InvokeHandlerEnvelopeTest.nativeReflectionConfigCoversEveryWireType` | Suite SDK · Handler HTTP Lite originale · mapping e metadati del runtime. |
| `InvokeHandlerInterruptedCallbackShutdownTest.boundedShutdownWaitsForInterruptedCallbackToReleaseReservation` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerInterruptedCallbackShutdownTest.stopPreservesCallerInterruptWhileStillDrainingCallbackOwnership` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerLimitsWireTest.inputAndOutputCapsUseCanonicalWireOutcomes` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerLimitsWireTest.callbackAndHandlerSaturationAreDistinctRetryableOutcomes` | Contratto parziale · suite SDK per il codice emesso. La [scheda retry](control-plane-retry.md) verifica la decisione di dispatch in Rust. |
| `InvokeHandlerLimitsWireTest.boundedStopReleasesAFullOwnedCallbackQueueAndTheActiveCallbackOnExit` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerLimitsWireTest.stopBetweenHandlerReservationAndRegistrationReleasesThePermit` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerOwnershipTest.requestAdmittedAfterStopBeginsGetsTheContractStoppingOutcome` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerOwnershipTest.shutdownDrainsAnActiveOwnedCallbackWorkerAndLeavesNoNamedThread` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerOwnershipTest.shutdownClosesTheCallbackExecutorCreatedByTheHandler` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerOwnershipTest.shutdownLeavesAnInjectedCallbackExecutorOpen` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerTcpBodyDeadlineTest.partialTcpUploadTimesOutWithoutStartingHandlerOrRetainingCapacity` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeHandlerTest.successfulInvocation` | Wire e SDK reale · inoltro di input, metadati e identificatori. Il comportamento diretto dell’handler è verificato dalla suite SDK. |
| `InvokeHandlerTest.successfulInvocation_sendsDispatchAttemptOnCallback` | Wire e SDK reale · callback correlato, esito archiviato, tentativo 2 e replay senza nuovo invio. |
| `InvokeHandlerTest.coldStartHeaders` | Suite SDK · Handler HTTP Lite originale · risposta, validazione, contesto o code del runtime. |
| `InvokeHandlerTest.handlerErrorReturns500` | Suite SDK · Handler HTTP Lite originale · risposta, validazione, contesto o code del runtime. |
| `InvokeHandlerTest.handlerRejectedExecutionExceptionRemainsAHandlerError` | Suite SDK · Handler HTTP Lite originale · risposta, validazione, contesto o code del runtime. |
| `InvokeHandlerTest.missingExecutionIdReturns400` | Suite SDK · Handler HTTP Lite originale · risposta, validazione, contesto o code del runtime. |
| `InvokeHandlerTest.getMethodReturns405` | Suite SDK · Handler HTTP Lite originale · risposta, validazione, contesto o code del runtime. |
| `InvokeHandlerTest.malformedJsonReturns400` | Suite SDK · Handler HTTP Lite originale · risposta, validazione, contesto o code del runtime. |
| `InvokeHandlerTest.handlerTimeoutReturns504` | Suite SDK · Handler HTTP Lite originale · risposta, validazione, contesto o code del runtime. |
| `InvokeHandlerTest.callbackDispatchUsesBoundedWorkerAndQueue` | Suite SDK · Handler HTTP Lite originale · risposta, validazione, contesto o code del runtime. |
| `InvokeHandlerTest.handlerThreadReceivesIdentityForEachInvocation` | Wire e SDK reale · inoltro di input, metadati e identificatori. Il comportamento diretto dell’handler è verificato dalla suite SDK. |
| `RuntimeControlTest.corpusDeadlineAndAttemptControlsAreRetained` | Suite SDK · Stato, contesto o controllo di esecuzione del runtime SDK. |
| `RuntimeLimitsTest.callbackReservationPrecedesHandlerAndBothReleaseExactlyOnce` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `RuntimeLimitsTest.aSerializedCallbackHoldsOnlyItsOwnSize` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `RuntimeLimitsTest.rejectsInvalidOrInconsistentLimits` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `SaturationCorpusRuntimeMismatchTest.dispatchRetryIdentityMatchesRealResponsesAndCallbacks` | Contratto parziale · suite SDK per il codice emesso. La [scheda retry](control-plane-retry.md) verifica la decisione di dispatch in Rust. |
| `sdks/java-lite/SharedFailureWireCorpusTest.executesSharedFailureLifecycle` | Contratto condiviso nel corpus originale. Il probe a processo verifica retry e replay per i casi elencati sotto. La matrice completa di saturazione e failure resta a carico dei runner SDK. |
| `RuntimeMetricsTest.countersIncrementCorrectly` | Suite SDK · Endpoint o metriche del runtime SDK. |
| `RuntimeMetricsTest.registryIsDedicated` | Suite SDK · Endpoint o metriche del runtime SDK. |
