# Test SDK Java Spring

L’inventario elenca 137 metodi annotati. Ogni metodo continua
a essere eseguito dalla suite SDK originale. Le righe collegano la
copertura Rust solo dove il comportamento attraversa il control plane.
I [probe locali](../sdk-compatibility-progress.md) avviano il runtime
originale, un proxy per il retry e il control plane Rust.

| Metodo Java | Verifica al confine del port |
| --- | --- |
| `FunctionContextTest.getExecutionId_returnsMdcValue` | Wire e SDK reale · inoltro di input, metadati e identificatori. Il comportamento diretto dell’handler è verificato dalla suite SDK. |
| `FunctionContextTest.getExecutionId_returnsNullWhenNotSet` | Suite SDK · Contesto di esecuzione e logger del runtime Java. |
| `FunctionContextTest.getTraceId_returnsMdcValue` | Wire e SDK reale · inoltro di input, metadati e identificatori. Il comportamento diretto dell’handler è verificato dalla suite SDK. |
| `FunctionContextTest.getLogger_returnsNonNull` | Suite SDK · Contesto di esecuzione e logger del runtime Java. |
| `MetricsEndpointTest.health_isExposed` | Suite SDK · Endpoint o metriche del runtime SDK. |
| `MetricsEndpointTest.metrics_isExposed` | Suite SDK · Endpoint o metriche del runtime SDK. |
| `NanofaasFunctionAnnotationTest.annotationIsMetaAnnotatedWithComponent` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `NanofaasFunctionAnnotationTest.annotationHasRuntimeRetention` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `NanofaasAutoConfigurationTest.runtimeSettings_bindsAndNormalizesEnvironmentValues` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `NanofaasAutoConfigurationTest.runtimeSettings_convertsBlankValuesToNull` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `sdks/java/BoundedJsonTest.returnsTheSingleBoundedSerializationForReuse` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `sdks/java/BoundedJsonTest.abortsCustomSerializationAtTheByteLimit` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackClientDeadlineTest.configuredAttemptCountAndReadDeadlineBoundCallbackRetention` | Suite SDK · Deadline del client callback del runtime. |
| `CallbackClientSerializedTest.sendsTheAlreadyBoundedBytesWithoutObjectGraphReserialization` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackClientTest.sendResult_success_buildsUrlAndSendsBody` | Wire e SDK reale · callback correlato, esito archiviato, tentativo 2 e replay senza nuovo invio. |
| `CallbackClientTest.sendResult_successWithoutTraceId_usesInjectedDefaultTraceHeader` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_urlAlreadyEndsWithComplete_usesUrlAsIs` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_nullBaseUrl_returnsFalse` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_blankBaseUrl_returnsFalse` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_nullExecutionId_returnsFalse` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_blankExecutionId_returnsFalse` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_retryableFailure_thenSucceeds` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_allRetriesFail_returnsFalse` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_errorResult_sendsErrorPayload` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_permanent4xxFailure_isNotRetried` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_usesInjectedCallbackSettings` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_urlEndsWithComplete_stillUsesCorrectExecutionId` | Suite SDK · composizione dell’URL quando è già presente il suffisso di completamento. Il probe a processo usa un URL base. |
| `CallbackClientTest.sendResult_normalizesTrailingSlashAndCompleteSuffix` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_urlWithTrailingWhitespaceAndSlash_isNormalized` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_interruptedDuringRetry_returnsFalseAndRestoresInterruptFlag` | Suite SDK · Client SDK originale · URL, header, serializzazione o retry in uscita dal runtime. |
| `CallbackClientTest.sendResult_doesNotStringifySuccessfulOutputs` | Copertura lato server · `callback_output_preserves_raw_number_precision`. La serializzazione SDK è verificata nel test originale. |
| `CallbackClientTest.sendResult_sendsStructuredJsonNodeOutputWithoutMessageConverter` | Copertura lato server · `callback_output_preserves_raw_number_precision`. La serializzazione SDK è verificata nel test originale. |
| `CallbackCorpusProjectionTest.actualCallbacksOmitOnlyAbsentEnvelopeFields` | Copertura lato server · la prova `callback_selected_status_headers_and_encoding_follow_java_source` verifica il consumo dell’envelope. La suite SDK verifica la sua produzione. |
| `CallbackDispatcherBoundedSerializationTest.abortsPathologicalCallbackSerializationBeforeQueueing` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherLimitsTest.legacySubmitAlsoReservesTheFiniteCallbackByteBudget` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherLimitsTest.aQueuedCallbackHoldsItsSerializedSizeRatherThanTheMaximumPayload` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherLimitsTest.rejectsAnOversizedSerializedCallbackBeforeQueueing` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherLimitsTest.boundedStopReleasesRunningAndQueuedReservations` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherLimitsTest.reservesCallbackCountAndBytesBeforeHandlerAndReleasesThemExactlyOnce` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherLimitsTest.submittedReservationIsOwnedUntilPhysicalCallbackExit` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherTest.submit_delegatesToCallbackClient` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherTest.submit_returnsFalseWhenQueueIsFull` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherTest.submit_dispatchesMultipleCallbacksConcurrently` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherTest.shutdown_waitsForRunningCallbacksToFinish` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackDispatcherTest.shutdown_pastItsDeadlineWaitsForTheInterruptedCallbackToExit` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackLoggingTest.callbackWorkerHasOwnIdentityAndIsCleanAfterDeliveryFailure` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `CallbackPayloadTest.success_hasNullEnvelopeFieldsByDefault` | Copertura lato server · la prova `callback_selected_status_headers_and_encoding_follow_java_source` verifica il consumo dell’envelope. La suite SDK verifica la sua produzione. |
| `CallbackPayloadTest.successWithEnvelope_carriesFields` | Copertura lato server · la prova `callback_selected_status_headers_and_encoding_follow_java_source` verifica il consumo dell’envelope. La suite SDK verifica la sua produzione. |
| `CallbackPayloadTest.serializedFieldNamesMatchInvocationResult` | Copertura lato server · la prova `callback_selected_status_headers_and_encoding_follow_java_source` verifica il consumo dell’envelope. La suite SDK verifica la sua produzione. |
| `ColdStartTrackerTest.firstInvocation_returnsTrueOnlyOnce` | Suite SDK · Stato, contesto o controllo di esecuzione del runtime SDK. |
| `ColdStartTrackerTest.initDurationMs_isNonNegative` | Suite SDK · Stato, contesto o controllo di esecuzione del runtime SDK. |
| `ColdStartTrackerTest.initDurationMs_doesNotIncludeHandlerTime` | Suite SDK · Stato, contesto o controllo di esecuzione del runtime SDK. |
| `ColdStartTrackerTest.initDurationMs_beforeMarkFirstRequestArrival_returnsMinusOne` | Suite SDK · Stato, contesto o controllo di esecuzione del runtime SDK. |
| `ColdStartTrackerTest.markFirstRequestArrival_isIdempotent` | Suite SDK · Stato, contesto o controllo di esecuzione del runtime SDK. |
| `HandlerExecutorCancellationTest.interruptRequestsHandlerCancellationButRetainsPermitUntilPhysicalExit` | Suite SDK · Stato, contesto o controllo di esecuzione del runtime SDK. |
| `HandlerExecutorLimitsTest.rejectsAdmissionAfterStopWithLifecycleSpecificSignal` | Suite SDK · Ammissione e rilascio del permit dell’handler nel runtime. |
| `HandlerExecutorLimitsTest.rejectsASecondPhysicalHandlerAndReleasesCapacityOnRealExit` | Suite SDK · Ammissione e rilascio del permit dell’handler nel runtime. |
| `HandlerExecutorTest.commonTimeoutEnvironmentValueUsesMilliseconds` | Suite SDK · Esecuzione locale dell’handler nel runtime. |
| `HandlerExecutorTest.execute_handlerCompletesBeforeTimeout_returnsResult` | Suite SDK · Esecuzione locale dell’handler nel runtime. |
| `HandlerExecutorTest.execute_handlerExceedsTimeout_throwsTimeoutException` | Suite SDK · Esecuzione locale dell’handler nel runtime. |
| `HandlerExecutorTest.execute_handlerThrowsRuntimeException_propagatesException` | Suite SDK · Esecuzione locale dell’handler nel runtime. |
| `HandlerRegistryTest.resolve_singleHandler_returnsIt` | Suite SDK · Selezione dei bean nella configurazione Spring del runtime. |
| `HandlerRegistryTest.resolve_singleHandler_resolve_twice_returnsSameInstance` | Suite SDK · Selezione dei bean nella configurazione Spring del runtime. |
| `HandlerRegistryTest.resolve_noHandlers_throwsIllegalState` | Suite SDK · Selezione dei bean nella configurazione Spring del runtime. |
| `HandlerRegistryTest.resolve_multipleHandlers_withFunctionHandlerSet_returnsNamedBean` | Suite SDK · Selezione dei bean nella configurazione Spring del runtime. |
| `HandlerRegistryTest.resolve_multipleHandlers_withoutFunctionHandlerSet_throwsIllegalState` | Suite SDK · Selezione dei bean nella configurazione Spring del runtime. |
| `HandlerRegistryTest.resolve_multipleHandlers_errorMessageListsAvailableBeans` | Suite SDK · Selezione dei bean nella configurazione Spring del runtime. |
| `HandlerRegistryTest.resolve_multipleHandlers_unknownFunctionHandlerName_throwsIllegalState` | Suite SDK · Selezione dei bean nella configurazione Spring del runtime. |
| `HttpClientConfigOwnershipTest.springClosesTheHttpClientCreatedByItsConfiguration` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `HttpClientConfigOwnershipTest.configurationDoesNotCloseAnUnrelatedHttpClient` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `HttpClientConfigOwnershipTest.unrelatedHttpClientsDoNotMakeCallbackClientResolutionAmbiguous` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `HttpClientConfigOwnershipTest.namedCallbackClientOverrideWinsAlongsideUnrelatedClient` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `InvocationRuntimeContextResolverTest.resolve_headerExecutionIdOverridesInjectedExecutionId` | Suite SDK · Stato, contesto o controllo di esecuzione del runtime SDK. |
| `InvocationRuntimeContextResolverTest.resolve_blankHeaderExecutionIdFallsBackToInjectedExecutionId` | Suite SDK · Stato, contesto o controllo di esecuzione del runtime SDK. |
| `InvocationRuntimeContextResolverTest.resolve_nullTraceIdFallsBackToInjectedTraceId` | Suite SDK · Stato, contesto o controllo di esecuzione del runtime SDK. |
| `InvokeControllerBoundedOutputTest.rejectsCustomOutputBeforeBuildingAnUnlimitedJsonTree` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeControllerCancellationTest.interruptedInvocationEmitsCanonicalTerminalCallbackAndNoWireSuccess` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeControllerLimitsTest.handlerSaturationReturnsCanonicalRetryable429` | Contratto parziale · suite SDK per il codice emesso. La [scheda retry](control-plane-retry.md) verifica la decisione di dispatch in Rust. |
| `InvokeControllerLimitsTest.stoppedRuntimeReturnsCanonicalRetryable503` | Contratto parziale · suite SDK per il codice emesso. La [scheda retry](control-plane-retry.md) verifica la decisione di dispatch in Rust. |
| `InvokeControllerLimitsTest.callbackSaturationRejectsBeforeHandlerWithCanonicalRetryable429` | Contratto parziale · suite SDK per il codice emesso. La [scheda retry](control-plane-retry.md) verifica la decisione di dispatch in Rust. |
| `InvokeControllerLimitsTest.oversizedOutputReturnsCanonical500AndStillSubmitsBoundedErrorCallback` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeControllerTest.markedTextPlainHttpAndCallbackCarryTheSameStringOutput` | Copertura lato server · `marked_http_and_callback_publish_the_same_keyed_result_in_both_orders` e `marked_reply_uses_json_values_regardless_of_media_type`; l’SDK verifica la forma prodotta dal runtime. |
| `InvokeControllerTest.invoke_success_returnsOkWithOutput` | Wire e SDK reale · inoltro di input, metadati e identificatori. Il comportamento diretto dell’handler è verificato dalla suite SDK. |
| `InvokeControllerTest.invoke_withDispatchAttemptHeader_sendsAttemptOnCallback` | Wire e SDK reale · callback correlato, esito archiviato, tentativo 2 e replay senza nuovo invio. |
| `InvokeControllerTest.invokeController_delegatesExecutionIdAndTraceResolution` | Suite SDK · Handler HTTP Spring originale · risposta, validazione o log dal lato del runtime. |
| `InvokeControllerTest.invoke_handlerThrows_returns500AndSendsErrorCallback` | Suite SDK · Handler HTTP Spring originale · risposta, validazione o log dal lato del runtime. |
| `InvokeControllerTest.invoke_handlerThrowsWithoutMessage_returnsStable500AndCallbackPayload` | Copertura lato server · `failure_without_error_details_becomes_unspecified_error` per callback senza dettagli. I messaggi prodotti dall’handler restano nella suite SDK. |
| `InvokeControllerTest.invoke_callbackFails_stillReturnsOk` | Suite SDK · Handler HTTP Spring originale · risposta, validazione o log dal lato del runtime. |
| `InvokeControllerTest.invoke_noExecutionId_returnsBadRequest` | Suite SDK · Handler HTTP Spring originale · risposta, validazione o log dal lato del runtime. |
| `InvokeControllerTest.invoke_blankHeaderAndBlankEnv_returnsBadRequest` | Suite SDK · Handler HTTP Spring originale · risposta, validazione o log dal lato del runtime. |
| `InvokeControllerTest.invoke_handlerTimesOut_returns504AndSendsErrorCallback` | Suite SDK · Handler HTTP Spring originale · risposta, validazione o log dal lato del runtime. |
| `InvokeControllerTest.invoke_normalizesOutputOnceForResponseAndCallback` | Copertura lato server · `callback_output_preserves_raw_number_precision`. La serializzazione SDK è verificata nel test originale. |
| `InvokeControllerTest.coldStartHeader_isReportedOnlyForFirstResolvedInvocation` | Suite SDK · Handler HTTP Spring originale · risposta, validazione o log dal lato del runtime. |
| `InvokeControllerTest.invoke_handlerReturnsHandlerResponse_usesItsStatusAndHeaders` | Wire e SDK reale · status scelto dall’handler, header ammessi, callback archiviato e replay. |
| `InvokeControllerTest.invoke_handlerReturnsHandlerResponse_dropsDisallowedHeaders` | Copertura lato server · la [policy degli header](shared-protocol.md#header-e-status-funzione) verifica i campi consumati dal control plane. Il runtime verifica allowlist, segnalazioni e valori invalidi al proprio confine. |
| `InvokeControllerTest.invoke_handlerReturnsHandlerResponse_disallowedHeaderLogsWarnWithHeaderNameAndExecutionId` | Suite SDK · Handler HTTP Spring originale · risposta, validazione o log dal lato del runtime. |
| `InvokeControllerTest.invoke_handlerReturnsHandlerResponse_dedupedHeaderIsNamedInWarnAlongsideDisallowedOne` | Suite SDK · Handler HTTP Spring originale · risposta, validazione o log dal lato del runtime. |
| `InvokeControllerTest.invoke_handlerReturnsHandlerResponse_invalidStatusCodeFallsBackToPlatformError` | Copertura lato server · la [policy degli header](shared-protocol.md#header-e-status-funzione) verifica i campi consumati dal control plane. Il runtime verifica allowlist, segnalazioni e valori invalidi al proprio confine. |
| `InvokeControllerTest.invoke_handlerReturnsPlainValue_behavesExactlyAsToday` | Copertura lato server · `marked_http_and_callback_publish_the_same_keyed_result_in_both_orders` e `marked_reply_uses_json_values_regardless_of_media_type`; l’SDK verifica la forma prodotta dal runtime. |
| `InvokeControllerTest.invoke_handlerReturnsHandlerResponseWithEncoding_emitsEncodingHeader` | Wire e SDK reale · envelope binario 201 con `base64`, media type preservato e replay. |
| `InvokeControllerTest.invoke_base64EnvelopeWithBinaryContentType_preservesContentTypeAndWritesJsonString` | Wire e SDK reale · envelope binario 201 con `base64`, media type preservato e replay. |
| `InvokeControllerTest.invoke_handlerReturnsHandlerResponseWithoutEncoding_omitsEncodingHeader` | Copertura lato server · la prova `callback_selected_status_headers_and_encoding_follow_java_source` verifica il consumo dell’envelope. La suite SDK verifica la sua produzione. |
| `InvokeControllerTest.invoke_handlerReturnsPlainValue_neverEmitsEncodingHeader` | Copertura lato server · la prova `callback_selected_status_headers_and_encoding_follow_java_source` verifica il consumo dell’envelope. La suite SDK verifica la sua produzione. |
| `InvokeControllerTest.invoke_handlerCannotSpoofEncodingHeaderThroughItsOwnHeadersMap` | Copertura lato server · la prova `callback_selected_status_headers_and_encoding_follow_java_source` verifica il consumo dell’envelope. La suite SDK verifica la sua produzione. |
| `InvokeControllerTest.invoke_passesCallerHeadersFromBodyToHandler` | Wire e SDK reale · inoltro di input, metadati e identificatori. Il comportamento diretto dell’handler è verificato dalla suite SDK. |
| `InvokeLimitsWireTest.inputAndOutputCapsHaveCanonicalWireResponses` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `InvokeLimitsWireTest.callbackAndHandlerSaturationHaveDistinctCanonicalWireResponses` | Contratto parziale · suite SDK per il codice emesso. La [scheda retry](control-plane-retry.md) verifica la decisione di dispatch in Rust. |
| `InvokeLimitsWireTest.stoppingHasCanonicalWireResponse` | Contratto parziale · suite SDK per il codice emesso. La [scheda retry](control-plane-retry.md) verifica la decisione di dispatch in Rust. |
| `JsonOutputNormalizerTest.toJsonNode_preservesStructuredMapOutput` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `JsonOutputNormalizerTest.toJsonNode_preservesNullAsJsonNull` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `JsonOutputNormalizerTest.toJsonNode_wrapsSerializationFailureWithClearException` | Suite SDK · Serializzazione, limiti o ownership del callback nel runtime SDK. |
| `LoggingEnvironmentPostProcessorTest.conventionalHostLogbackResourceIsPreserved` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `LoggingEnvironmentPostProcessorTest.isRegisteredUnderTheInterfaceSpringBootLoads` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `LoggingEnvironmentPostProcessorTest.optInSelectsSharedConfigButDefaultAndHostConfigArePreserved` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `MetricsControllerTest.metrics_registryAvailable_returnsOkWithScrape` | Suite SDK · Endpoint o metriche del runtime SDK. |
| `MetricsControllerTest.metrics_registryNull_returns503` | Suite SDK · Endpoint o metriche del runtime SDK. |
| `NanofaasRuntimeHintsTest.registersCallbackPayloadAndErrorInfoForJacksonBinding` | Suite SDK · Configurazione e risorse del runtime SDK. |
| `RuntimePayloadLimitFilterDeadlineTest.stalledBodyReadIsCancelledAtConfiguredDeadline` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `RuntimePayloadLimitFilterTest.rejectsOversizedChunkedBodyBeforeControllerAndDoesNotRetainAnUnlimitedCopy` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `RuntimePayloadLimitFilterTest.bufferedBodyNotifiesANonBlockingReaderThatEverythingIsAvailable` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `RuntimePayloadLimitsBoundedTest.normalizesFromOneBoundedSerializationWithoutUnlimitedTraversal` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `RuntimePayloadLimitsBoundedTest.returnsTheNormalizedTreeFromTheBoundedBytes` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `RuntimePayloadLimitsTest.measuresSerializedOutputAgainstFiniteLimit` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `RuntimePayloadLimitsTest.rejectsNonPositiveLimit` | Suite SDK · Ammissione, serializzazione o risorse proprie del runtime SDK. |
| `RuntimeSoakMetricsTest.registersOwnerGaugesOnlyForSoak` | Suite SDK · Endpoint o metriche del runtime SDK. |
| `RuntimeSoakMetricsTest.callbackGaugesReadAndReleaseAuthoritativeReservations` | Suite SDK · Endpoint o metriche del runtime SDK. |
| `sdks/java/SaturationAdapterMutationTest.rejectsSelfConsistentCorpusMutations` | Suite SDK · Oracle e misure dei proprietari delle risorse nello SDK. |
| `sdks/java/SaturationRuntimeObservationTest.outputCounterObservesRealOutputBeforeDraining` | Suite SDK · Oracle e misure dei proprietari delle risorse nello SDK. |
| `sdks/java/SharedFailureWireCorpusTest.executesSharedFailureLifecycle` | Contratto condiviso nel corpus originale. Il probe a processo verifica retry e replay per i casi elencati sotto. La matrice completa di saturazione e failure resta a carico dei runner SDK. |
| `sdks/java/SharedSaturationWireCorpusTest.executesSharedScenariosAgainstRuntimeOwners` | Contratto condiviso nel corpus originale. Il probe a processo verifica retry e replay per i casi elencati sotto. La matrice completa di saturazione e failure resta a carico dei runner SDK. |
| `TraceLoggingFilterTest.bothHeaders_populatesMDC` | Suite SDK · Filtro MDC del runtime Spring. |
| `TraceLoggingFilterTest.noHeaders_mdcRemainsEmpty` | Suite SDK · Filtro MDC del runtime Spring. |
| `TraceLoggingFilterTest.onlyTraceHeader_setsOnlyTraceId` | Suite SDK · Filtro MDC del runtime Spring. |
| `TraceLoggingFilterTest.filterChainException_mdcStillCleaned` | Suite SDK · Filtro MDC del runtime Spring. |
| `TraceLoggingFilterTest.blankExecutionHeader_fallsBackToEnvExecutionId` | Suite SDK · Filtro MDC del runtime Spring. |
| `TraceLoggingFilterTest.blankTraceHeader_fallsBackToEnvTraceId` | Suite SDK · Filtro MDC del runtime Spring. |
| `TraceLoggingFilterTest.restoresParentContextAfterNestedRequestAndFailure` | Suite SDK · Filtro MDC del runtime Spring. |
