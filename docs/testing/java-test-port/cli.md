# CLI

Riferimenti Java sotto `clients/cli/src/test/java/it/unimib/datai/nanofaas/cli`.
I nomi Rust nella scheda rimandano a [cli_contract.rs](../../../clients/cli/tests/cli_contract.rs),
che avvia il binario e osserva le richieste su loopback.

Baseline locale `cargo test --locked --offline -p nanofaas-cli`.
95 passati e 2 ignorati prima di aggiungere nuovi test. Al primo incremento, 104 passati e 2 ignorati in un target Cargo pulito.

## Esecuzioni

| Caso Java · `commands/exec/ExecGetCommandTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `basicGetPrintsJson` | GET sull'esecuzione richiesta e JSON su stdout con exit 0 | Equivalente · `exec_get_prints_the_execution_json` |
| `watchWithTerminalStateExitsImmediately` | Primo stato `success`, una sola GET, stdout con lo stato ed exit 0 | Portato · `exec_watch_stops_on_each_terminal_status` |
| `watchPollsUntilTerminal` | Stampa `running` e poi `error`, due GET ed exit 0 | Portato · `exec_watch_stops_on_each_terminal_status` |
| `watchExitsOnTimeoutTerminalState` | Primo stato server `timeout`, una sola GET ed exit 0 | Portato · `exec_watch_stops_on_each_terminal_status` |
| `watchDeadlineExceededExitsNonZero` | Stato ancora attivo al termine del budget locale, exit diverso da zero | Equivalente · `exec_watch_never_polls_again_after_its_deadline` verifica anche assenza di GET successive e un messaggio diagnostico |

La proposta DeepSeek per gli stati terminali è stata adattata al fixture locale e rivista. In una copia temporanea, togliendo `timeout` dagli stati terminali, il test fallisce perché osserva un polling extra. Il test sul codice intatto passa.

## Invocazione sincrona

| Caso Java · `commands/invoke/InvokeCommandTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `invokeWithInlineJson` | POST a `:invoke`, JSON inline e risposta con execution ID | Equivalente · `invoke_sends_the_java_invocation_request_and_headers` |
| `invokeWithFileData` | Legge `@file`, trasmette l'input e termina con exit 0 | Equivalente · `invoke_reads_the_payload_from_a_file` |
| `invokeWithOptionalHeaders` | Propaga idempotency key, trace ID e timeout in millisecondi | Equivalente · `invoke_sends_the_java_invocation_request_and_headers` |
| `invokeWithStdinData` | Legge `@-`, trasmette l'input e termina con exit 0 | Equivalente · `invoke_reads_the_payload_from_stdin` |
| `invokeWithNonExistentFileExitsNonZero` | File mancante produce errore | Equivalente · `invoke_reports_a_missing_input_file` |
| `invokeWithInvalidJsonExitsNonZero` | JSON invalido produce errore | Equivalente · `invoke_rejects_invalid_json_without_calling_the_server` |
| `invokeMarked201ExitsZero` | Status funzione 201 marcato e con envelope, exit 0 | Portato · `invoke_marked_201_prints_the_body_and_exits_0` |
| `invokeMarked404PrintsEnvelopeAndExitsOne` | Status funzione 404 marcato, envelope su stdout ed exit 1 | Equivalente · `invoke_marked_404_prints_the_body_and_exits_1` |
| `invokeMarked204PrintsStatusCode` | Status funzione 204 marcato con body vuoto, stampa lo status ed exit 0 | Equivalente · `invoke_empty_204_with_marker_prints_status_code_only` |

## Invocazione asincrona

| Caso Java · `commands/invoke/EnqueueCommandTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `enqueueWithInlineData` | Consulta OpenAPI, POST a `:enqueue`, exit 0 e ID su stdout | Equivalente · `enqueue_uses_the_advertised_contract_and_requires_accepted_status` |
| `enqueueWithOptionalHeaders` | Invia trace ID e idempotency key dopo la discovery | Equivalente · lo stesso test asserisce entrambi gli header |
| `enqueueWithFileData` | Dopo la discovery, inoltra il JSON letto da `@file` | Portato · `enqueue_reads_file_and_stdin_after_discovery` |
| `enqueueWithStdinData` | Dopo la discovery, inoltra il JSON letto da `@-` | Portato · `enqueue_reads_file_and_stdin_after_discovery` |
| `enqueueWithNonExistentFileExitsNonZero` | La capability esiste e un file mancante rende la richiesta non valida | Portato · `enqueue_rejects_bad_input_without_posting_after_discovery` |
| `enqueueWithInvalidJsonExitsNonZero` | La capability esiste e JSON invalido produce errore | Portato · `enqueue_rejects_bad_input_without_posting_after_discovery` |
| `enqueueWhenAsyncUnsupportedMakesOnlyContractRequestAndReportsError` | OpenAPI privo della route async, una sola GET e una diagnostica | Portato · `enqueue_with_no_route_only_fetches_openapi` |

## Configurazione locale

| Caso Java · `config/ConfigStoreTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `roundTripYamlConfig` | Salvataggio e rilettura di contesto ed endpoint YAML | Specifico Java per il salvataggio interno. Nessun comando Java scrive la configurazione mediante `ConfigStore.save`. Rust legge la stessa forma YAML in `explicit_config_overrides_the_default_home_config` |
| `endpointEnvOverrideWins` | `NANOFAAS_ENDPOINT` prevale sull'endpoint del contesto | Equivalente · `endpoint_env_overrides_the_selected_context` |
| `contextEnvOverrideSelectsDifferentContext` | `NANOFAAS_CONTEXT` sceglie un contesto diverso da quello corrente | Equivalente per l'endpoint osservabile · `context_selection_is_env_then_current_context` |
| `legacyNamespacePropertyIsIgnored` | Una proprietà legacy del contesto non cambia l'endpoint | Equivalente per la regola di deserializzazione · `config_unknown_fields_are_ignored` verifica la stessa classe di chiavi; `Context` Rust conosce solo `endpoint` |
| `setContextsNullCreatesEmptyMap` | Il setter Java normalizza la mappa nulla | Portato per il fallback osservabile · `endpoint_falls_back_to_localhost_when_config_selects_no_context` prova `contexts: null`. Il setter del POJO è specifico Java |
| `configWithNoCurrentContextResolvesNullContextName` | Assenza di contesto corrente, nessuna selezione implicita di una voce | Portato · `endpoint_falls_back_to_localhost_when_config_selects_no_context` verifica esplicitamente l'endpoint di default |
| `missingConfigFileReturnsDefaultResolvedContext` | File assente, caricamento senza errore e impostazioni predefinite | Portato · lo stesso test verifica file assente e destinazione HTTP di default |

## Comando radice e funzioni

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `RootCommandTest.exposesOnlyBackendNeutralCommands` | L'interfaccia radice espone i sei gruppi previsti | Portato · `root_help_lists_the_backend_neutral_commands` verifica l’insieme esatto |
| `RootCommandTest.helpPrintsUsage` | L'help radice ha exit 0 e mostra Usage | Equivalente · `help_is_available_at_every_level` |
| `RootCommandTest.leafHelpPrintsUsage` | `fn list --help` ha exit 0 e identifica il comando | Portato · `help_is_available_at_every_level` verifica il path nella riga Usage |
| `RootCommandTest.newLeafCommandsPrintUsage` | Help specifico di `fn replicas`, `fn update`, `control-plane info` e `control-plane config patch` | Portato · inclusi i quattro argv in `help_is_available_at_every_level` con verifica del path |
| `RootCommandTest.globalOptionIsAcceptedAfterSubcommands` | Un'opzione globale dopo il sottocomando viene applicata | Equivalente · `list_prints_name_and_image_per_line` prova `--endpoint` dopo il sottocomando, con destinazione effettiva verificata |
| `RootCommandTest.versionComesFromTheBuild` | La CLI dichiara la versione da cui è stata costruita | Equivalente · `version_uses_the_cli_build_version_without_loading_config` |
| `RootCommandTest.commandWithNoEndpointExitsNonZero` | Un errore di connessione al control plane produce un exit nonzero | Equivalente per l'errore di trasporto · `unavailable_endpoint_is_a_runtime_error` usa una porta assente su loopback. Il fallback all'endpoint di default resta nel caso ConfigStore |
| `RootCommandTest.namespaceOptionIsNotAccepted` | L'opzione globale obsoleta `--namespace` non è riconosciuta | Portato · `unknown_flag_is_a_usage_error` prova anche `--namespace` |
| `RootCommandTest.configOptionLoadsFromCustomPath` | `--config` legge il file esplicito, con il suo endpoint | Equivalente · `explicit_config_overrides_the_default_home_config` |
| `RootCommandTest.endpointOptionOverridesConfig` | Il processo contatta l'endpoint esplicito | Equivalente · `endpoint_precedence_is_cli_then_env_then_context` prova anche che le altre due destinazioni restano inutilizzate |
| `FnGetCommandTest.getFoundFunctionPrintsJsonResponse` | GET di una funzione esistente e JSON su stdout | Equivalente · `get_prints_function_json` |
| `FnGetCommandTest.getNotFoundExitsNonZero` | Il 404 produce un esito di errore | Equivalente · `get_reports_a_missing_function_as_a_runtime_error` |
| `FnDeleteCommandTest.deleteReturns204ExitZero` | DELETE corretto e exit 0 per il 204 | Equivalente · `delete_success_is_silent` |
| `FnListCommandTest.listReturnsTwoFunctions` | Elenco con una riga per funzione | Equivalente · `list_prints_name_and_image_per_line` |
| `FnListCommandTest.listReturnsEmptyWhenNoFunctions` | Lista vuota dà exit 0 e stdout vuoto | Portato · `list_prints_nothing_when_there_are_no_functions` |
| `FnUpdateCommandTest.updatePatchesFunction` | Dopo la discovery, PATCH alla funzione con soli campi mutabili | Equivalente · `function_update_checks_the_contract_and_sends_only_mutable_fields` |
| `FnUpdateCommandTest.updateRejectsEmptyPatchLocally` | Patch vuota produce un errore senza inviare PATCH | Equivalente · lo stesso test controlla sequenza di richieste e diagnostica |
| `FnUpdateCommandTest.updateRejectsImmutableFieldsLocally` | Campo immutabile produce un errore senza inviare PATCH | Equivalente · lo stesso test prova `queueSize` e verifica che la PATCH sia inviata soltanto nel caso valido |
| `FnReplicasCommandTest.getReplicasPrintsStatusJson` | Dopo la discovery, stampa le repliche effettive e desiderate | Equivalente · `function_replicas_checks_both_operations_and_accepts_zero` |
| `FnReplicasCommandTest.setReplicasPutsBody` | Discovery e PUT su `/replicas` con numero richiesto | Equivalente per il contratto del PUT · lo stesso test verifica metodo, URI, due richieste per la mutazione e payload con zero. Il caso numerico positivo può condividere quella prova |
| `FnReplicasCommandTest.setZeroReplicasIsAllowed` | Numero zero accettato e inviato come JSON | Equivalente · lo stesso test asserisce payload e stdout |
| `FnReplicasCommandTest.setNegativeReplicasFailsLocallyWithoutHttp` | Valore negativo rifiutato senza HTTP | Equivalente · lo stesso test controlla la sequenza aggregata e la diagnostica prima della discovery |
| `FnReplicasCommandTest.replicasWhenUnsupportedMakesOnlyContractRequestAndReportsError` | Solo discovery e diagnostica se manca il supporto | Equivalente per l'assenza di supporto · lo stesso test usa una route con il solo GET e verifica che la singola GET di discovery resti l'unica richiesta del caso |

## Build e formati

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `NativeReflectConfigCoverageTest.everyRecordInTheCliIsRegisteredForNativeSerialization` | I record scansionati sono elencati nei metadati GraalVM | Specifico Java · Rust usa serializzazione generata a compile time e i test di contratto esercitano i tipi via HTTP |
| `NativeReflectConfigCoverageTest.theYamlConfigFileTypeIsRegistered` | Registra il tipo della configurazione YAML per GraalVM | Specifico Java · il percorso osservabile di lettura YAML è coperto da `explicit_config_overrides_the_default_home_config` |
| `JsonInputTest.readsJsonFromStandardInput` | `@-` legge lo stdin e produce il JSON previsto | Equivalente · `invoke_reads_the_payload_from_stdin` verifica il JSON sul wire |
| `CliTestSupport` | Helper Java per raccogliere stdout e costruire test dei comandi | Supporto · il banco Rust esistente usa `run_cli`, `FakeServer` e `RecordedRequest` |

## Applicazione della configurazione

| Caso Java · `FnApplyCommandTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `applyFirstRegisterSucceeds` | POST al registro, una richiesta ed exit 0 con 201 | Equivalente · `apply_posts_the_spec_and_stays_silent_on_201` |
| `applyOnConflictMutableDifferencePatches` | POST, GET e PATCH del solo aggiornamento mutabile | Equivalente · `apply_patches_a_mutable_change_even_when_replacement_is_allowed` |
| `applyOnConflictImmutableDifferenceRequiresReplace` | Senza replace, differenza immutabile rifiutata dopo POST e GET | Equivalente · `apply_duplicate_with_a_different_image_is_refused_without_mutation` |
| `applyOnConflictImmutableDifferenceWithReplaceDeletesThenPosts` | Replace con successo restaura l'operatività con la nuova specifica | Portato · `apply_replaces_an_immutable_change_without_rolling_back_on_success` verifica la sequenza esatta, la nuova immagine e exit 0 |
| `applyOnConflictSkipsReplaceWhenSameSpec` | Specifica equivalente evita modifica o cancellazione | Equivalente · `apply_duplicate_with_same_effective_spec_is_a_noop` |
| `applyDoesNotReplaceUnchangedManagedDeployment` | Differenze di rappresentazione di un deployment invariato non inducono rimpiazzo | Equivalente · `apply_ignores_derived_deployment_endpoint_and_equivalent_control_defaults` |
| `applyOnConflictRetriesWhenGetReturnsNull` | POST 409 e GET 404, poi un nuovo POST | Equivalente · `apply_retries_the_post_when_the_409_race_was_already_deleted` |
| `applyNon409ErrorExitsNonZero` | Un 500 durante la prima registrazione produce exit di errore | Portato · `apply_reports_registration_errors_without_retrying` |
| `applyImageNotFoundShowsSpecificMessage` | Il 422 IMAGE_NOT_FOUND alla prima registrazione espone una diagnostica specifica | Portato · lo stesso test copre 422, exit e assenza di richieste ulteriori |
| `applyImageAuthFailureShowsSpecificMessage` | Il 424 IMAGE_PULL_AUTH_REQUIRED espone una diagnostica specifica | Portato · lo stesso test copre 424, exit e assenza di richieste ulteriori |

## Comandi di ispezione del control plane

| Caso Java · `commands/controlplane/ControlPlaneCommandTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `contractPrintsOpenApiBodyUnchanged` | Stampa il documento HTTP esattamente come ricevuto | Equivalente · `control_plane_contract_prints_the_original_bytes` |
| `infoPrintsMetadataAndCapabilities` | Mostra metadati e capability async presenti | Equivalente · `control_plane_info_fetches_only_advertised_metadata_and_accepts_a_missing_route` confronta l'intero JSON di stdout |
| `infoWithoutMetadataCapabilitySkipsMetadataRoute` | Async attiva e build metadata assente, sola discovery e metadata null | Portato · lo stesso test include questa combinazione e verifica la sequenza delle GET |
| `infoMetadata404KeepsCapabilitiesAndNullMetadata` | Metadata dichiarato ma endpoint 404, preserva le capability e stampa null | Equivalente · lo stesso test asserisce capability e output |

## Evidenza locale Java

Con JDK 25, `./gradlew --no-daemon --console=plain :nanofaas-cli:test`
ha rilevato cinque casi deploy che richiedono `docker` sul PATH. Il
riesame dei messaggi ha confermato che si fermavano all'avvio del processo
Docker, prima di contattare il control plane simulato. La ripetizione con
uno stub isolato, che riconosce `docker buildx build` e restituisce
successo solo se il Dockerfile esiste, ha completato 196 casi senza
errori. Questo esercita i flussi CLI/HTTP. La build nativa dell'immagine
rimane una verifica separata.

## Client HTTP

Righe sotto `http/ControlPlaneClientTest`. Le coperture a livello CLI
verificano il wire e sono sufficienti dove il tipo concreto del client
Java non aggiunge una garanzia pubblica.

| Casi Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `listFunctionsUsesExpectedPath` · `registerFunctionPostsJsonToExpectedPath` | Metodi, URI, decodifica della lista e JSON di registrazione | Equivalente sul wire · `list_prints_name_and_image_per_line` e `apply_posts_the_spec_and_stays_silent_on_201` |
| `invokeSyncPostsToExpectedPath` · `invokeSyncSendsOptionalHeaders` | Invia invocation e header, decodifica l'execution ID | Equivalente · `invoke_sends_the_java_invocation_request_and_headers` |
| `getFunctionOrNullReturnsSpecWhenFound` · `getFunctionOrNullReturnsNullOn404` | Legge la funzione o riconosce l'assenza senza inventare una configurazione | Equivalente · `get_prints_function_json` e `apply_retries_the_post_when_the_409_race_was_already_deleted` |
| `getFunctionReadsRequestedExecutionModeFromResponseContract` | Tiene separati modo richiesto DEPLOYMENT ed effettivo EXTERNAL | Portato · `get_prints_function_json` usa DEPLOYMENT richiesto ed EXTERNAL effettivo e verifica l'intero stdout |
| `deleteFunctionSendsDeleteTo204` · `deleteFunctionSilentOn404` · `deleteFunctionServerErrorThrows` | DELETE corretto, 204 e 404 idempotenti, 500 diagnosticato | Equivalente · `delete_success_is_silent`, `delete_404_is_an_idempotent_success` e `delete_server_error_is_a_runtime_error` |
| `enqueuePostsToExpectedPathWith202` · `enqueueNon202ThrowsControlPlaneHttpException` | Enqueue accetta solo 202 e propaga l'esito di errore | Equivalente per il contratto · `enqueue_uses_the_advertised_contract_and_requires_accepted_status` verifica 202 e rifiuto di 200; il caso Java usa 500 |
| `getExecutionUsesExpectedPath` · `getExecutionErrorThrows` | GET esecuzione, contenuto e rifiuto del 404 | Equivalente · `exec_get_prints_the_execution_json` e `exec_get_reports_a_missing_execution_as_a_runtime_error` |
| `openApiReturnsBodyUnchanged` · `capabilitiesParsesOpenApiBooleans` | Byte originali e cinque capability dedotte dalla spec | Equivalente · `control_plane_contract_prints_the_original_bytes` e `control_plane_info_fetches_only_advertised_metadata_and_accepts_a_missing_route` |
| `invokeReturnsFunctionDecidedNon200` · `invokeReturnsFunctionDecided201` · `invokeReturnsSyntheticResponseFor204` | Se il runtime marca lo status, distingue successo, errore e body vuoto | Equivalente per il rendering CLI · test `invoke_marked_404_prints_the_body_and_exits_1`, `invoke_marked_201_prints_the_body_and_exits_0` e `invoke_empty_204_with_marker_prints_status_code_only`. L'intermediario del client Java espone più dettagli del rendering 204 |
| `invokeSyncErrorThrows` · `invokeUnmarked404StillThrows` | Uno status di piattaforma senza marker è un errore, senza envelope funzione sintetico | Portato · `invoke_platform_errors_without_marker_are_runtime_errors` asserisce 404, 502 e 503, body nella diagnostica e stdout vuoto |
| `updateFunctionPatchesWithOnlyNonNullFields` | PATCH con campi mutabili presenti e non nulli | Equivalente · `function_update_checks_the_contract_and_sends_only_mutable_fields` |
| `getReplicasParsesStatusResponse` · `setReplicasAllowsZero` | Legge lo stato replica e accetta zero nel PUT | Equivalente · `function_replicas_checks_both_operations_and_accepts_zero` |
| `setReplicasPutsBodyToExpectedPath` | PUT JSON con conteggio positivo | Portato · `function_replicas_checks_both_operations_and_accepts_zero` include il valore 3 e verifica metodo, path, body e Content-Type |
| `getRuntimeConfigReturnsAggregateSnapshot` · `getRuntimeConfigNamespaceReturnsUntypedJsonNode` | GET globale e del namespace preservano la forma JSON | Equivalente · `runtime_config_get_selects_global_and_namespace_endpoints` |
| `validateRuntimeConfigPostsValuesToExpectedPath` · `patchRuntimeConfigPatchesExpectedBody` | POST validate con valori, PATCH con revisione e valori e risultato leggibile | Equivalente per metodo, path, body e forma della risposta CLI · `runtime_config_cli_discovers_capability_and_reads_only_missing_revision` |
| `functionNameWithReservedCharactersIsPercentEncoded` · `functionNameWithSlashIsEncodedNotSplit` | Il nome viene codificato in un segmento, anche quando contiene slash e spazi | Portato · `function_names_are_percent_encoded_as_path_segments` prova slash, spazi, hash e punto interrogativo nella stessa richiesta |
| `runtimeConfigNamespaceIsPercentEncoded` | Il namespace con carattere riservato resta un segmento | Portato · `runtime_config_get_selects_global_and_namespace_endpoints` asserisce il path con `%23` |
| `openApiNon200ThrowsControlPlaneHttpException` · `non2xxResponseThrowsControlPlaneHttpException` · `updateFunctionNon200Throws` · `getReplicasPreserves400` · `setReplicasPreserves503` | I singoli metodi conservano status HTTP e body dell'errore quando richiesto | Portato · `management_commands_report_the_upstream_status_and_error_body` verifica i cinque comandi, body, status, metodo e path |
| `getRuntimeConfigNon200ThrowsWithBodyPreserved` · `validateRuntimeConfig422ThrowsWithBodyPreserved` | Il 404 globale mantiene il body e il 422 di validazione conserva i dettagli | Equivalente nell'interfaccia CLI · `runtime_config_reports_missing_namespaces_and_validation_errors` verifica 404 globale e del namespace e dettagli del 422. Il 404 produce la diagnostica operativa, come il comando Java, invece di esporre il body del client interno |

## Deploy

| Caso Java · `commands/deploy/DeployCommandTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `deployWithInvalidFunctionExitsNonZero` (tre fixture) | Immagine omessa, immagine vuota o build spec mancante causano errore prima del build | Portato · `deploy_rejects_an_invalid_or_absent_manifest_before_build_or_http` prova le tre fixture e verifica zero processi di build e zero richieste |
| `deployWithMissingFileExitsNonZero` | Manifesto assente produce esito di errore | Portato · lo stesso test prova un path assente sul comando `deploy` |
| `deployDockerBuildFailsExitsNonZero` | Un build fallito produce errore prima della registrazione | Equivalente a livello di processo e API · `deploy_respects_build_failure_and_podman_push_policy` usa uno stub che restituisce 17 e verifica zero richieste |
| `deploySuccessRegistersFunction` | Il build riuscito precede POST al registro | Portato · `deploy_applies_the_built_image_and_forwards_replace` prova build Docker simulato e primo POST 201 con immagine attesa |
| `deployOn409ChangedImageRequiresReplace` | Dopo build, POST 409 e GET con immagine differente. Senza replace, nessun DELETE | Portato · lo stesso test verifica POST e GET senza DELETE se il flag è assente |
| `deployOn409ChangedImageWithReplaceDeletesThenPosts` | Il flag di deploy raggiunge apply e, dopo conflitto, esegue DELETE e POST | Portato · lo stesso test verifica il flag nel comando deploy, DELETE e POST con la nuova immagine |
| `deployOn409SameSpecSkipsReplace` | Dopo conflitto, una specifica equivalente evita mutazioni | Portato · lo stesso test prova lo spec invariato con sole POST e GET |
| `deployOn409NullGetRetries` | Dopo conflitto, il GET 404 consente un solo nuovo POST | Portato · lo stesso test prova POST 409, GET 404 e un solo nuovo POST |

## Comando runtime-config

| Casi Java · `ControlPlaneConfigCommandTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `inputPlainValuesMapYieldsNullRevisionAndValues` · `inputValuesKeyWithoutRevisionIsPlainMap` · `inputBooleanWordIsPreservedAsString` | Senza revisione, una mappa YAML resta la mappa dei valori. La chiave values e la stringa on conservano il significato | Portato · `runtime_config_cli_discovers_capability_and_reads_only_missing_revision` verifica i body PATCH e validate, più la discovery della revisione |
| `inputEnvelopeYieldsRevisionAndValues` | Estrae revisione e valori dall'envelope | Equivalente · lo stesso test asserisce il body PATCH con revisione esplicita e nessuna GET dello snapshot |
| `inputNonObjectYamlIsRejected` · `inputNonObjectValuesWithRevisionIsRejected` · `inputNonNumericRevisionIsRejected` | Rifiuta tipi errati, compresi stringhe e decimali nella revisione | Portato · `runtime_config_patch_rejects_invalid_revision_without_sending_a_mutation` verifica la diagnostica e nessuna PATCH |
| `getPrintsAggregateSnapshotJson` · `getNamespacePrintsNamespaceJson` | Stampa snapshot globale e sezione specifica | Equivalente · `runtime_config_get_selects_global_and_namespace_endpoints` confronta il JSON e i path |
| `get404ReportsDisabledWithEnablementFlag` · `validate422PrintsErrors` | Mostra l'opzione di abilitazione sul 404 e gli errori di validazione sul 422 | Portato per il GET globale e equivalente per 422 · `runtime_config_reports_missing_namespaces_and_validation_errors` |
| `validatePrintsResultJson` · `patchUsesSuppliedRevision` · `patchFetchesRevisionWhenAbsent` · `patch409SurfacesCurrentRevision` | POST validate preserva il risultato. PATCH usa la revisione esplicita o fa una GET e diagnostica il conflitto | Portato per il 200 con revisione esplicita, equivalente negli altri casi · `runtime_config_cli_discovers_capability_and_reads_only_missing_revision` |
| `patchFetchesRevision404MapsToDomainMessage` · `configWhenUnsupportedReportsNotSupportedByThisBuild` | Se manca la capability o lo snapshot, diagnostica e nessuna mutazione | Portato · `runtime_config_patch_stops_when_a_prerequisite_is_missing` verifica la sequenza di sole GET |

## Capability OpenAPI nel client

| Casi Java · `ControlPlaneCapabilitiesTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `detectsAllCapabilitiesFromOpenApi` · `coreEnqueueStubYieldsFalseAsyncCapability` · `missingMethodYieldsFalseCapability` | Le capability esposte seguono i metodi e gli status annunciati | Equivalente · `control_plane_info_fetches_only_advertised_metadata_and_accepts_a_missing_route` verifica le cinque capability abilitate e lo stub enqueue 501 con il solo GET delle repliche |
| `invalidYamlThrowsIllegalArgumentException` | OpenAPI malformata rifiutata prima di usare i metadati | Portato · `control_plane_info_rejects_malformed_openapi_before_fetching_metadata` verifica la diagnostica CLI e una sola GET |

## Rollback della registrazione e prova delle funzioni

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `FunctionApplierTest.replaceRollsBackWhenRegisterFailsAfterDelete` · `FunctionApplierTest.replaceMapsImageNotFoundAndStillRollsBack` | Ripristina la funzione e le repliche precedenti, poi riporta l'errore originale | Equivalente · `apply_replace_restores_managed_spec_and_replica_count_after_registration_failure` verifica sequenza e payload |
| `FunctionApplierTest.replaceReportsUnrestorableWhenRollbackFailsToo` | Se fallisce anche la nuova registrazione della vecchia funzione, riporta entrambe le cause e non cambia le repliche | Portato · lo stesso test asserisce il testo di entrambe le cause e zero PUT dopo il ripristino fallito. L'eccezione Java con causa soppressa è specifica di Java |
| `FunctionApplierTest.replaceReportsUnrestorableWhenReplicaRollbackFails` | Se la vecchia funzione è registrata ma lo scaling non riesce, l'esito resta un errore | Equivalente a livello operativo · lo stesso test asserisce che l'errore indica la funzione già registrata e il numero di repliche che non è stato ripristinato |
| `FnTestCommandTest.testPayloadDirectoryInvokesWithInputOnlyAndPasses` | Legge una directory e invia l'input all'invocazione escludendo aspettative e descrizione | Equivalente · `function_test_runs_sorted_json_cases_and_reports_mixed_results` verifica directory, metodo, path, envelope esatto e casi passati |
| `FnTestCommandTest.testPayloadMismatchReturnsNonZero` · `FnTestCommandTest.testPayloadFailsWhenInvocationStatusIsNotSuccess` | Output diverso o stato funzione errato falliscono e spiegano il motivo | Equivalente · lo stesso test verifica exit 1, atteso e ricevuto, stato d'errore e riepilogo |
| `FnTestCommandTest.testFunctionDecidedErrorStatusFailsEvenWhenBodyStatusIsSuccess` · `FnTestCommandTest.testPayloadPassesWhenFunctionDecidedStatusMatchesExpectedStatusCode` · `FnTestCommandTest.testPayloadFailsWhenStatusDiffersFromExpectedStatusCode` | Gli status marcati prevalgono sulla sola etichetta success del body e si confrontano con lo status atteso | Portato · `function_test_compares_the_marked_http_status_even_if_the_body_says_success` verifica 404 inatteso, 422 atteso e 200 diverso da quello atteso |
| `FnTestCommandTest.testPayloadResolvesJsonAssetInputRelativeToPayloadFile` | Un riferimento a un asset è relativo al file che lo usa | Equivalente · `function_test_runs_sorted_json_cases_and_reports_mixed_results` verifica il JSON trasmesso, `function_test_resolves_references_from_a_bare_payload_path` copre anche il nome di file privo di directory |

## Build, YAML e JSON del client

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `BuildSpecLoaderTest.extractsXCliBuildFromYaml` · `BuildSpecLoaderTest.resolvesBuildPathsFromTheManifestDirectory` | Estrae i parametri del build, risolve il contesto dal manifesto e il Dockerfile dal contesto | Equivalente · `deploy_uses_manifest_paths_and_ordered_arguments_before_applying` asserisce argv completo con un manifesto in sottodirectory |
| `BuildSpecLoaderTest.throwsWhenXCliBuildMissing` · `BuildSpecLoaderTest.throwsWhenContextMissing` | Rifiuta l'assenza del blocco build o del suo contesto | Portato · `deploy_rejects_an_invalid_or_absent_manifest_before_build_or_http` verifica le due diagnostiche e zero effetti |
| `BuildSpecLoaderTest.defaultsAppliedWhenFieldsOmitted` | Dockerfile di default, push attivo, nessuna piattaforma o build arg | Portato · `deploy_respects_build_failure_and_podman_push_policy` verifica gli argv esatti per il caso Docker con i default |
| `ContainerBuildTest.buildsExpectedCommandLine` · `ContainerBuildTest.commandWithMultipleBuildArgs` | Valori e ordine degli argomenti del build | Portato per Podman ed equivalente per Docker · `deploy_uses_manifest_paths_and_ordered_arguments_before_applying` asserisce tutti gli argv per entrambi |
| `ContainerBuildTest.commandWithoutPushPlatformOrDockerfile` | Nessun push né platform e Docker carica l'immagine in locale | Equivalente al confine di deploy · i test verificano Docker `--load` e Podman senza `--push` o `--platform`. Il caso senza `-f` chiama il builder Java direttamente con file nullo. Entrambi i loader pubblici risolvono un Dockerfile di default |
| `ContainerBuildTest.commandWithBlankPlatformOmitsPlatformFlag` | La piattaforma con soli spazi non genera il flag | Portato per Podman in `deploy_respects_build_failure_and_podman_push_policy`. La risoluzione di `platform` è condivisa da Docker e Podman |
| `ContainerBuildTest.podmanThrowsExceptionWhenPushIsRequested` · `ContainerBuildTest.rejectsUnknownRuntime` | Rifiuta push con Podman e runtime sconosciuto prima del build | Portato per runtime sconosciuto ed equivalente per Podman · `deploy_respects_build_failure_and_podman_push_policy` verifica diagnostica, zero processi di build e zero richieste |
| `YamlIOTest.readValidYamlReturnsParsedObject` | Manifesta YAML con nome, immagine e timeout produce una specifica | Equivalente sul wire · `apply_posts_the_spec_and_stays_silent_on_201` verifica il corpo di registrazione, `apply_patches_a_mutable_change_even_when_replacement_is_allowed` verifica la propagazione del timeout |
| `YamlIOTest.readNonExistentFileThrowsUncheckedIOException` | Manifesto assente produce un errore di lettura | Portato · `deploy_rejects_an_invalid_or_absent_manifest_before_build_or_http` verifica diagnostica, zero build e zero richieste |
| `YamlIOTest.readTreeReturnsJsonNode` · `YamlIOTest.readTreePreservesBooleanWordsAsStrings` | La mappa YAML diventa JSON e mantiene i valori testuali | Equivalente · `runtime_config_cli_discovers_capability_and_reads_only_missing_revision` verifica la mappa e il valore testuale on nel corpo HTTP |
| `YamlIOTest.readTreeNonExistentFileThrowsUncheckedIOException` | File YAML grezzo assente produce errore di lettura | Portato · `runtime_config_patch_stops_when_a_prerequisite_is_missing` verifica diagnostica ed esclude la mutazione |
| `YamlIOTest.readStrictRejectsUnknownProperties` | PATCH con chiavi sconosciute non viene inviata | Equivalente · `function_update_checks_the_contract_and_sends_only_mutable_fields` verifica il rifiuto della chiave immutabile con nessuna PATCH per quel caso |
| `HttpJsonTest.fromJsonWithInvalidJsonThrows` | Una risposta HTTP con JSON invalido produce errore | Portato · `get_rejects_an_invalid_json_response` prova diagnostica ed exit CLI |
| `HttpJsonTest.toJsonAndFromJsonRoundTrip` | Il nome sopravvive a serializzazione e parsing | Equivalente per la forma pubblica · `apply_posts_the_spec_and_stays_silent_on_201` verifica il nome nel POST e `get_prints_function_json` il JSON in lettura |
| `HttpJsonTest.functionDetailsCarriesTheBackendObjectNamesThroughTheCli` | Nomi degli oggetti del provider sopravvivono a `fn get` | Portato · `get_prints_function_json` confronta l'intero stdout includendo `deploymentObjects` |
| `HttpJsonTest.constructorWithCustomMapper` · `HttpJsonTest.mapperReturnsNonNull` | API Java di configurazione e accesso a Jackson | Specifico Java · Rust usa Serde e verifica il formato nel client e nel CLI |

## Confronto della specifica applicata

| Caso Java · `FunctionDetailsMatchesTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `offloadPolicyChangeAloneTriggersMismatch` · `identicalOffloadPolicyMatches` · `manifestWithoutOffloadBlockDoesNotForceReRegister` | Policy offload esplicitamente diversa richiede sostituzione; identica o omessa non la richiede | Portato · `apply_requires_replacement_when_an_explicit_immutable_field_changes` prova l'aggiunta. `apply_accepts_omitted_optional_and_provider_derived_fields` prova identità, cambio e omissione nel manifesto |
| `mutablePatchPopulatesChangedMutableFieldsAndLeavesTheRestNull` · `mutablePatchIsEmptyWhenNothingMutableChanges` · `mutablePatchLeavesUnspecifiedMutableValuesNull` | PATCH contiene soltanto i valori richiesti e diversi, ed è vuota se non c'è aggiornamento | Portato · `apply_patch_only_contains_explicit_mutable_differences` confronta il JSON esatto della PATCH e prova PATCH vuota |
| `mutablePatchIncludesChangedConcurrencyControl` · `mutablePatchOmitsAbsentConcurrencyControl` · `mutableOnlyChangesAreNotImmutable` · `concurrencyControlChangeIsMutableNotImmutable` | Un blocco controllo richiesto e diverso si aggiorna senza sostituire la funzione | Portato · lo stesso test confronta il blocco esplicito, prova l'omissione anche con scaling presente e verifica assenza di differenze immutabili |
| `imageCommandEnvResourcesQueueSizeAreImmutable` · `executionModeAndRuntimeModeAndRuntimeCommandAreImmutable` | Cambiare uno dei campi immutabili comporta sostituzione, incluso il default DEPLOYMENT se omessa la modalità rispetto a EXTERNAL | Portato · `apply_requires_replacement_when_an_explicit_immutable_field_changes` cambia un campo per caso su EXTERNAL e verifica PATCH vuota. Per le funzioni gestite `managed_apply_replays_explicit_template_even_after_desired_state_is_saved` verifica il retry di immagine e ambiente |
| `scalingStrategyMinMaxAndMetricsAreImmutable` · `imagePullSecretsAndOffloadAreImmutable` · `endpointUrlChangeIsImmutableForExternal` | Strategia, limiti, metriche, credenziali d'immagine, policy offload e URL EXTERNAL richiedono sostituzione | Portato · lo stesso test verifica ogni campo singolarmente |
| `endpointUrlDifferenceIsIgnoredForDeployment` · `omittedRuntimeModeIsNotAnImmutableDifference` | Un URL derivato dal provider e la modalità runtime omessa non causano sostituzione | Portato · `apply_accepts_omitted_optional_and_provider_derived_fields` |
| `noDifferencesMeansNoImmutableDifferences` | Spec uguale permette un no-op | Equivalente sul wire · `apply_duplicate_with_same_effective_spec_is_a_noop`. La prova unit sulla matrice immutabile asserisce anche l'assenza di differenze nel baseline |
| `mutablePatchConvergesForStatedStaticPerPod` · `mutablePatchConvergesForBudgetedManifest` · `mutablePatchStillConvergesForNonDeployment` | Lo spec applicato di nuovo non ripete la PATCH, anche se il provider Java ha risolto i default | Portato · `apply_does_not_repeat_a_converged_concurrency_control_patch` prova STATIC_PER_POD, BUDGETED con default di DEPLOYMENT e BUDGETED EXTERNAL |

## Configurazione locale senza contesto

`endpoint_falls_back_to_localhost_when_config_selects_no_context` prova il
file assente, la mappa nulla e l'assenza di contesto corrente. Il proxy
locale asserisce la destinazione assoluta senza occupare la porta 8080.
Completa i corrispondenti casi `ConfigStoreTest` per il comportamento
pubblico. Il salvataggio e l'oggetto con campi null espliciti rimangono
interni Java. La CLI Java in produzione chiama soltanto la lettura del
`ConfigStore`.
