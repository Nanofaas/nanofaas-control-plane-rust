# Metriche delle invocazioni e rate limiting

Sono classificati 23 metodi Java di `controlplane.service`. Il limitatore
decide prima dell'ammissione. Il registro di capacità associa i contatori e
i timer alla generazione. L'endpoint di gestione legge le osservazioni e
le espone in formato Prometheus.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `CompletionMetricsGenerationFenceRegressionTest.aLateCompletionAfterRemoveAndReRegisterDoesNotContaminateTheNewGenerationsMeters` | L'esito tardivo resta leggibile e non contribuisce ai contatori della nuova registrazione | Portato · `re_registration_fences_a_late_completion` verifica il successo della vecchia richiesta, quattro contatori ancora a zero per la sostituta e un solo successo dopo un nuovo POST |
| `InvocationObservationsTest.readsNeverCreateOrResurrectMetersAndSnapshotsRetainOnlyValues` | Le letture non creano serie e un'osservazione passata resta un valore dopo la sostituzione | Portato · `terminal_timers_record_active_and_passive_paths_and_fence_generations` verifica la vista vuota prima della registrazione e dopo cento letture successive al ritiro. La nuova generazione ha contatori e timer a zero, mentre lo snapshot precedente conserva dispatch e durate originali. |
| `MetricsTest.completionSeparatesPathAndOutcomeAndRemovesAllSeries` | Ogni coppia route/esito ha un timer distinto e le serie spariscono alla cancellazione | Portato · `completion_timers_distinguish_path_and_outcome_and_stay_removed` popola due successi sync e un successo, un errore e un timeout async. Verifica le sei combinazioni path/esito nello stesso scrape e l’assenza di tutte le serie del nome dopo DELETE. La funzione di controllo conserva i propri timer. |
| `MetricsTest.coldStart_incrementsCounter` | Un tentativo freddo concluso incrementa il contatore corretto | Equivalente · `active_success_and_error_record_cold_warm_once` |
| `MetricsTest.warmStart_incrementsCounter` | Un tentativo caldo concluso incrementa il contatore corretto | Equivalente · `active_success_and_error_record_cold_warm_once` |
| `MetricsTest.initDuration_registersTimer` | La durata di inizializzazione arriva al timer in unità corrette | Equivalente · `advanced_and_soak_export_histograms_completion_series_and_profile_gauge` verifica un campione da 42 ms come 0,042 s |
| `MetricsTest.queueWait_registersTimer` | L'intervallo in attesa di dispatch alimenta il timer | Equivalente · `advanced_and_soak_export_histograms_completion_series_and_profile_gauge` e `retry_records_original_admission_and_only_the_final_attempt_latency` |
| `MetricsTest.e2eLatency_registersTimer` | L'intervallo da ammissione a esito alimenta il timer | Equivalente · `basic_profile_exports_latency_and_e2e_summaries_only` e `retry_records_original_admission_and_only_the_final_attempt_latency` |
| `MetricsTest.timers_reusesSameBundleOnWarmPath` | La serie già registrata viene aggiornata al successivo campione | Equivalente al confine Prometheus · in `completion_timers_distinguish_path_and_outcome_and_stay_removed` il secondo tentativo caldo incrementa lo stesso conteggio del primo. `timer_family_metadata_is_emitted_once_for_multiple_functions` verifica l’unicità dei metadati. L’identità dei timer Micrometer riguarda Java. |
| `MetricsTest.removeFunction_removesRegisteredMeters` | La cancellazione rimuove le serie per il nome | Portato · `completion_timers_distinguish_path_and_outcome_and_stay_removed` verifica l’assenza di ogni campione con il nome rimosso, inclusi i timer dettagliati. |
| `MetricsTest.registerFunction_eagerlyCreatesCountersAtZero` | Prima del primo POST, i contatori della funzione esistono a zero | Equivalente · `application_zero_timeout_remove_and_reregister` |
| `MetricsTest.removedFunction_doesNotRecreateMetersUntilRegisteredAgain` | Una pubblicazione obsoleta non ripopola le serie | Portato · `completion_timers_distinguish_path_and_outcome_and_stay_removed` rilascia il backend soltanto dopo DELETE e verifica il successo della vecchia richiesta e l’assenza di serie in due scrape successivi. `re_registration_fences_a_late_completion` copre separatamente la sostituzione. |
| `PrometheusEndpointTest.actuatorPrometheus_exposesFunctionCountersAndLatencyTimer` | Il servizio espone contatore di dispatch e campione di latenza | Equivalente per composizione · `application_zero_timeout_remove_and_reregister` e `basic_profile_exports_latency_and_e2e_summaries_only` fanno lo scrape HTTP locale dopo invocazioni reali |
| `PrometheusEndpointTest.theWiredExpositionCarriesTheSwitchDurationBucketsTheSoakReads` | Prima dello switch lo scrape del profilo dettagliato include bucket e massimo | Portato · `advanced_and_soak_export_histograms_completion_series_and_profile_gauge` verifica al primo scrape il bucket `+Inf`, il conteggio e il massimo a zero. `basic_profile_exports_latency_and_e2e_summaries_only` controlla il massimo e il formato senza bucket per BASIC |
| `RateLimiterTest.allow_underLimit_returnsTrue` | Il budget disponibile ammette la richiesta | Equivalente · `fixed_window_admits_the_limit_then_refuses_until_the_next_second` |
| `RateLimiterTest.allow_atLimit_returnsFalse` | Al limite esatto la richiesta successiva è rifiutata | Equivalente · `fixed_window_admits_the_limit_then_refuses_until_the_next_second` |
| `RateLimiterTest.allow_afterWindowReset_allowsAgain` | Una finestra nuova riapre il budget | Equivalente · `fixed_window_admits_the_limit_then_refuses_until_the_next_second` |
| `RateLimiterTest.allow_underConcurrentLoad_neverExceedsLimit` | Il parallelismo non supera la quota | Equivalente · `concurrent_calls_never_over_admit_within_one_window` ammette esattamente 100 richieste su 8.000 |
| `RateLimiterTest.allow_windowRolledOverButCounterNotYetReset_wronglyRejectsAFreshRequest` | La prima richiesta della nuova finestra non eredita la saturazione | Equivalente · `fixed_window_admits_the_limit_then_refuses_until_the_next_second` con tempo esplicito |
| `RateLimiterTest.allow_concurrentWindowRollover_losesNoAdmission` | La gara sul rollover non perde slot della seconda finestra | Equivalente per risultato · `actual_java_clock_and_contention_probe_matches` confronta il totale esatto su due finestre contese con l'oracolo Java. Il test Java usa una barriera per allineare tutti i primi accessi |
| `RateLimiterTest.allow_concurrentCallsWithinOneWindow_neverExceedLimit` | Dentro una finestra le ammissioni concorrenti sono esattamente quelle disponibili | Equivalente · `concurrent_calls_never_over_admit_within_one_window` |
| `RateLimiterTest.allow_runtimeLimitChange_isRespectedAcrossWindowRollover` | L'abbassamento del limite vale subito e quello nuovo regge al rollover | Portato · `lowering_and_raising_the_limit_preserves_the_count_across_rollover` abbassa il limite da 5 a 2 con finestra satura, verifica il reset al rollover e poi libera esattamente due posti alzando il limite a 4 |
| `RateLimiterTest.allow_twoAdjacentWindows_eachAdmitUpToTheLimit` | Due secondi consecutivi ciascuno con quota piena | Equivalente · `adjacent_windows_each_admit_their_own_limit` |

## Riproduzione locale

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*CompletionMetricsGenerationFenceRegressionTest' \
  --tests '*InvocationObservationsTest' --tests '*PrometheusEndpointTest' \
  --tests 'it.unimib.datai.nanofaas.controlplane.service.MetricsTest' \
  --tests 'it.unimib.datai.nanofaas.controlplane.service.RateLimiterTest'
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --test m3_application_counters --test m3_function_timers --test rate_inputs_review
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features async-queue,sync-queue --test m3_application_counters --test m3_function_timers
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib rate
```
