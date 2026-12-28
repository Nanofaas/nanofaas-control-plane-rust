# Profili metriche e confini architetturali

La baseline Java ha eseguito 36 casi da 28 metodi, senza skip o
fallimenti. Il caso parametrizzato sulla provenienza delle classi
contribuisce nove esecuzioni. Le prove Rust delle metriche interrogano
il server su loopback. Le prove strutturali operano separatamente sul
grafo Cargo e sui riferimenti visibili nei sorgenti.

| Metodo Java | Invariante ed evidenza Rust |
| --- | --- |
| `MetricsProfileConfigurationTest.completionHistogramIsAvailableInAdvancedOnly` | Equivalente · `advanced_and_soak_export_histograms_completion_series_and_profile_gauge` verifica bucket e contatori azzerati per le combinazioni senza esiti. `basic_profile_exports_latency_and_e2e_summaries_only` verifica l’assenza della serie di completamento in BASIC. |
| `MetricsProfileConfigurationTest.basicKeepsOperationalMetricsAndDropsAdvancedMetrics` | Equivalente per composizione · `application_counters_are_profile_neutral_and_escape_labels` conserva dispatch e cold start. `basic_queue_gauges_and_counters_are_exported_without_effective_concurrency` verifica il filtro delle serie dettagliate. |
| `MetricsProfileConfigurationTest.everyMeterAControlLoopReadsSurvivesBasic` | Equivalente al confine pubblico · i due casi BASIC verificano i timer latency ed e2e, i contatori di dispatch e le serie per invocazioni in corso e coda. Nel port i controllori locali leggono le osservazioni dei proprietari delle risorse. |
| `MetricsProfileConfigurationTest.basicKeepsGlobalSyncQueueDepthAndDropsPerFunctionSeries` | Equivalente · `sync_metric_profiles_keep_globals_and_filter_named_series` verifica la presenza della serie aggregata e le sette serie per funzione esclusivamente in ADVANCED e SOAK. |
| `MetricsProfileConfigurationTest.advancedKeepsDetailedMetricsAndConfiguresFunctionTimerHistograms` | Equivalente · `advanced_and_soak_export_histograms_completion_series_and_profile_gauge` verifica serie e limiti dei bucket dopo un’invocazione reale. I contatori cold start sono verificati da `application_counters_are_profile_neutral_and_escape_labels`. |
| `MetricsProfileConfigurationTest.nonBasicPublishesTheSwitchDurationHistogramAndBasicDoesNot` | Portato · `scheduler_switch_timer_records_once_and_only_detailed_profiles_export_buckets` fa un cambio effettivo in ogni profilo. Il timer conta uno in tutti e tre, con bucket solo in ADVANCED e SOAK. |
| `MetricsProfileConfigurationTest.soakParsesCaseInsensitivelyAndUsesAdvancedHistogramConfiguration` | Equivalente · `configured_metrics_profile_trims_casefolds_and_accepts_advanced` verifica la normalizzazione. `advanced_and_soak_export_histograms_completion_series_and_profile_gauge` applica le stesse asserzioni sui bucket in entrambi i profili. |
| `MetricsProfileConfigurationTest.publishesActiveProfileAndRejectsUnknownValues` | Equivalente al confine HTTP · `dump_config_keeps_startup_validation` verifica il rifiuto all’avvio e le prove dei timer verificano la gauge esposta. Il [probe Java](../../../tools/java-oracles/application-metrics-export/README.md) distingue il nome della gauge Micrometer da `nanofaas_metrics_profile` esposto a Prometheus. |
| `MetricSelectionTest` (nove metodi) | Portati i sei sulla regola di scelta · i test di `shared/prometheus.rs` con lo stesso nome usano gli stessi casi. `aReaderAsksByName` riguarda i lettori del registro Micrometer, che in Rust non esistono. `twoProducersMayAgreeOnTheSameMetric` e `twoProducersMustNotDisagreeOnAMetric` differiscono: in Rust ogni famiglia ha una sola sorgente e la build di debug rifiuta la seconda, anche se uguale (`two_sources_must_not_write_the_same_metric`). |
| `PrometheusExportTest` (14 metodi) | Equivalente · `a_hidden_metric_leaves_neither_header_nor_series` e `a_timer_switched_on_in_basic_shows_count_and_sum_without_buckets`; `chosen_metrics_are_read_under_the_names_prometheus_gets` e `a_hidden_metric_to_keep_is_recorded` per le metriche da tenere. Il resto riguarda il registro Micrometer: in Rust i moduli leggono i proprietari dei dati, non le metriche esposte. |
| `MetricHistoryTest` (26 metodi) | Portato · i test di `metric_history.rs` con lo stesso nome usano gli stessi casi. `theSameLimitWrittenInAnotherWayIsNotAChange` è vero per costruzione: in Rust il limite di CPU è un `f64`, non un `BigDecimal`. |
| `MetricSamplerTest` (nove metodi) | Portato · i test di `metric_sampler.rs`. `whatIsKnownLaterCompletesItsTick` è `what_is_known_later_completes_its_tick`, che passa anche per i giri senza lettura dei consumi. `whatFunctionsUseIsReadEveryFifteenSeconds` è `the_usage_of_functions_is_read_every_fifteen_seconds`. Le pause e l’orologio che torna indietro sono casi di `a_tick_reached_too_late_is_skipped` e di `metric_history.rs`. Una lettura fallita non esiste: `read` non ha errori. La chiusura segue dal `JoinSet`, che ferma il suo lavoro quando viene lasciato. |
| `MetricsControllerTest` | Portato · i test di `metric_rows.rs`, con gli stessi casi e gli stessi messaggi. |
| `MetricHistoryConfigurationTest` | Portato · `the_history_sees_what_makes_two_readings_of_a_function_comparable`, `nothing_runs_when_there_is_nothing_to_read`, `the_usage_is_read_only_for_someone_who_sees_it` e `prometheus_gets_the_usage_of_a_deployed_function`. |
| `FunctionUsageProducerTest` (18 metodi) | Portato · i test di `function_usage.rs` con lo stesso nome usano gli stessi casi. In Rust una lettura che non finisce viene abbandonata, quindi al giro dopo la funzione viene chiesta di nuovo; Java aspetta quella vecchia. `a_backend_can_answer_at_the_deadline` è in più. |
| `LocalFunctionUsageTest` e `DockerStatsTest` | Portati · i test di `docker_usage.rs`, con la stessa risposta reale di Docker in `docker-stats.json`. Lo stesso controllo su un container vero è `scripts/function_usage_check.py` del repository Java, che accetta anche il server Rust. |
| `UsageTimelineTest` (13 metodi) | Portato · i test di `usage_timeline.rs` con lo stesso nome usano gli stessi casi. |
| `CgroupUsageTest` (sette metodi) | Portato · i test sul kernel e su Podman in `docker_usage.rs`. `anotherContainerWithTheSameNameIsAnotherReplica` è vero per costruzione: in Rust la replica è l’ID immutabile del container. |
| `KubeletUsageReaderTest` (11 metodi) | Portato · i test di `kubernetes_usage.rs`. `a_token_that_changes_between_two_readings_is_read_again` è in più, perché qui il client dei nodi è scritto nel provider. |
| `ContainerdRuntimeAdapterTest.usageIsMemoryWithoutTheDroppableCacheAndTheProcessTellsReplicasApart` | Portato · `only_the_replicas_in_service_are_read_and_the_silent_ones_are_named`. |
| `DeclaredMetricsTest` (tre metodi) | Equivalente · `Exposition` rifiuta un campione non dichiarato in ogni build di debug (`a_source_must_declare_what_it_writes`), quindi in ogni prova che legge le metriche. |
| `MeasuredWhileHiddenTest.theGovernorStillSeesTheLatencyOfACall` | Vero per costruzione · il governor legge i timer da `CapacityRegistry`. |
| `HiddenHpaMetricWarningTest` (cinque metodi) | Portato · i test di `hidden_hpa_metric.rs`; `an_hpa_that_cannot_see_its_metric_is_reported_at_every_registration_and_restart` osserva il processo. |
| `SoakMetricsConfigurationTest.registersRealOwnerValuesOnlyForSoak` | Equivalente · `soak_metrics_track_live_owners_and_release_after_completion` osserva un’esecuzione, 65 byte e un waiter a trasporto fermo, poi li vede tornare a zero. `process_metrics_report_this_process` verifica a riposo la coda di scadenza e le generazioni ritirate. |
| `SoakMetricsConfigurationTest.doesNotRegisterSoakMetricsForDefaultBasicOrAdvancedProfiles` | Portato · la stessa prova verifica l’assenza delle tre gauge SOAK mentre BASIC e ADVANCED hanno effettivamente un’invocazione viva. |
| `GcMetricsConfigurationTest.publishesOneSeriesPerCollectorWithoutRelyingOnNotifications` | Specifico dei collettori JVM e degli MXBean. |
| `GcMetricsConfigurationTest.namesEveryCollectorSoTheYoungAndFullPassesCanBeToldApart` | Specifico della distinzione dei collettori JVM. |
| `GcMetricsConfigurationTest.reportsCollectionsAndTimeAsNonNegativeTotals` | Specifico dei contatori JVM. |
| `GcMetricsConfigurationTest.doesNotPublishZeroCountersForAnUnavailableCollector` | Specifico dei valori sentinella degli MXBean JVM. |
| `GcMetricsConfigurationTest.marksGcCollectionMetricsUnavailableWhenThereAreNoUsableMxBeans` | Equivalente per la serie pubblicata · `process_metrics_report_this_process` verifica `nanofaas_gc_metrics_source{source="unavailable"}`. La selezione della fonte MXBean è specifica della JVM. |
| `GcMetricsConfigurationTest.startsAndClosesOneJfrFallbackWhenMxBeansAreAbsent` | Specifico del lifecycle di Java Flight Recorder. |
| `GcMetricsConfigurationTest.measuresGcFractionSinceMetricsObservationStarted` | Specifico del tempo osservato del GC. |
| `GcMetricsConfigurationTest.publishesTheShareOfWallClockSpentCollecting` | Specifico del GC JVM. Le [misure edge del port](../port-acceptance.md) usano RSS, CPU e quote del processo. |
| `CoreArchitectureSourceTest.recognizesOnlyClassesInsideTheCodeSource` | Specifico della provenienza bytecode Java. Il checker Rust delimita i file analizzati per percorso e verifica la risoluzione dei riferimenti inclusi. |
| `CoreArchitectureSourceTest.rejectsMissingLocations` | Specifico del code source JVM. `empty_selector_is_fatal` e `nested_layout_is_fatal_instead_of_silently_ignored` verificano il rifiuto di un’estrazione senza sorgenti dal perimetro atteso. |
| `CoreArchitectureSourceTest.theRealClassSourcesBelongToExactlyOneArtifact` | Specifico della proprietà del JAR di una classe. Il controllo Cargo separa appartenenza al workspace e grafo dell’artefatto per feature. |
| `ModuleBoundaryArchitectureTest.selectedProductionModulesUseOnlyContractsAndSharedLibraries` | Equivalente per i confini dichiarati del port · il checker verifica dieci regole sui sorgenti e la matrice Cargo controlla le dipendenze in ogni profilo legale. |
| `ModuleBoundaryArchitectureTest.rejectsCoreImplementationDependencies` | Equivalente · le fixture `direct_forbidden` e `application_violations` verificano il rifiuto dei riferimenti ai dettagli del provider e al coordinatore applicativo. |
| `ModuleBoundaryArchitectureTest.rejectsRuntimeImplementationDependencies` | Equivalente · `application_boundary_violations_are_reported` verifica che catalogo e client HTTP non importino la logica di runtime. |
| `ModuleBoundaryArchitectureTest.acceptsExistingContracts` | Equivalente · `clean_project_passes_all_rules` verifica le dichiarazioni dei moduli e i riferimenti ammessi. Le fixture di risoluzione Cargo verificano i profili provider consentiti. |
| `ModuleBoundaryArchitectureTest.rejectsConfigurationNameImpostor` | Specifico della allowlist Spring. Il controllo Rust usa ruolo, modulo risolto e sintassi del riferimento. La fixture `reexport_bypass` esercita un’importazione che tenterebbe di nascondere la provenienza del provider. |
| `ModuleBoundaryArchitectureTest.rejectsMissingSelectedModulesAndUnknownIds` | Equivalente per il contratto di composizione · `unknown_and_duplicate_module_requests_are_rejected` ed `effective_modules_must_match_exact_selection` esercitano ID ignoti e composizione incompleta in `xtask`. |
| `ModuleBoundaryArchitectureTest.acceptsCoreOnlySelection` | Equivalente · `architectural_validity_does_not_claim_implementation` accetta il core vuoto. La matrice controlla le dipendenze normali e di build per il core senza feature. |

Il controllo dei sorgenti ha passato 20 prove di fixture e dieci regole
nel repository. Il report ha esposto 9.406 riferimenti non risolti,
senza diagnostica fatale. Le fixture esercitano alias, re-export,
sintassi invalida e rami `cfg(test)`. L’estrazione combina i rami
`cfg`, esclude dai selettori i file sotto `tests/` e lascia fuori
i riferimenti presenti soltanto nei corpi delle macro e nel codice
generato. La [specifica](../../architecture/source-rules.md) documenta
questi limiti e il criterio per la diagnostica fatale.

Il controllo separato delle dipendenze ha passato 11 fixture e
2.501 profili Cargo per `x86_64-unknown-linux-gnu`, senza pacchetti
vietati. Il profilo core senza feature include 110 pacchetti tra
dipendenze normali e di build. Il controllo esclude le dipendenze di
test dai grafi dei profili e controlla i riferimenti tra membri del
workspace per ogni tipo di dipendenza dichiarata.

## Riproduzione

```sh
# Java, dalla copia di riferimento con JDK 25
./gradlew --no-daemon --offline -PjavaVersion=25 \
  -PcontrolPlaneModules=async-queue,sync-queue,runtime-config :control-plane:test \
  --tests '*GcMetricsConfigurationTest' --tests '*MetricsProfileConfigurationTest' \
  --tests '*SoakMetricsConfigurationTest' --tests '*ModuleBoundaryArchitectureTest' \
  --tests '*CoreArchitectureSourceTest'

# Rust, dalla radice del port
cargo test --locked --offline --no-default-features \
  --features runtime-config,async-queue,sync-queue,concurrency-control \
  -p nanofaas-control-plane --test m3_function_timers --test m3_sync_queue \
  --test m3_queue_metrics --test m3_application_counters --test m3_concurrency_control
cargo test --locked --offline --no-default-features -p nanofaas-control-plane --test observability
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --lib configured_metrics_profile_trims_casefolds_and_accepts_advanced
cargo test --locked --offline -p xtask --lib modules::tests
scripts/check_architecture.sh
```
