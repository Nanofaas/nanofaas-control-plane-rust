# Controllo della concorrenza

Sono classificati 66 metodi e due regole ArchUnit dichiarate come campi.
I due profili Java hanno eseguito tutti i 68 casi distinti. La composizione
sync ha passato 65 casi e quella async 67. Il governor Rust legge catalogo,
capacità, contatori e coda. La generazione di capacità possiede lo stato dei
controller e applica il limite. Le formule restano indipendenti dal governor.

Gli oracoli [statico e adattivo](../../../tools/java-oracles/concurrency-calculations/README.md),
[allocazione](../../../tools/java-oracles/concurrency-budget-allocation/README.md) e
[SLO e sojourn](../../../tools/java-oracles/slo-sojourn/README.md) sono prove
di calcolo e transizioni. Le prove HTTP e di generation fence coprono i
confini dell'applicazione. Le decisioni approvate D21 e D22 sono registrate
nella [revisione delle configurazioni dei controller](../../reviews/2026-12-03-controller-invalid-config.md).

## StaticPerPodConcurrencyControllerTest

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `multipliesTargetByReadyReplicas` | Limite proporzionale alle repliche pronte | Equivalente nella formula · `static_matches_original_oracle`, riga `target_two_ready_four` |
| `StaticPerPodConcurrencyControllerTest.neverExceedsTheConfiguredConcurrency` | Tetto della funzione vincolante | Equivalente · stesso oracolo, riga `ceiling` |
| `treatsZeroReadyReplicasAsOne` | Il moltiplicatore ha minimo uno | Equivalente · stesso oracolo, righe `zero_ready` e `negative_ready` |
| `StaticPerPodConcurrencyControllerTest.leavesConcurrencyUntouchedForOtherModes` | Il calcolo statico lascia invariato il limite degli altri modi | Equivalente · stesso oracolo, riga `mode_mismatch` |

## AdaptivePerPodConcurrencyControllerTest

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `growsTheTargetWhileServiceTimeStaysAtItsBest` | Crescita con tempo di servizio stabile | Equivalente · `adaptive_cooldown_edges_match_original_oracle` e `real_timer_growth_reaches_adaptive_target_three` |
| `shrinksTheTargetWhenServiceTimeDegrades` | Riduzione con degrado osservato | Equivalente · `adaptive_drifted_baseline_matches_original_oracle` |
| `holdsTheTargetWhileTheDownscaleCooldownIsPending` | Il cooldown ritarda la riduzione | Equivalente · `adaptive_cooldown_edges_match_original_oracle` |
| `holdsTheTargetWhenNoInvocationCompletedInTheInterval` | Nessun nuovo campione lascia invariato il target | Equivalente · `adaptive_invalid_delta_rebaselines_match_original_oracle` |
| `AdaptivePerPodConcurrencyControllerTest.neverExceedsTheConfiguredConcurrency` | Il valore effettivo rispetta il tetto | Equivalente · `adaptive_ceiling_and_replica_edges_match_original_oracle` |
| `keepsPerFunctionStateIndependent` | Campioni di una funzione non spostano l'altra | Equivalente · `adaptive_state_is_independent_and_fresh_after_reset` |
| `forgetsTheFunctionOnRemoval` | La rimozione ritira storia e ultima decisione | Equivalente · `retirement_drops_decision_and_state_and_replacement_starts_empty` |
| `AdaptivePerPodConcurrencyControllerTest.leavesConcurrencyUntouchedForOtherModes` | L'adattivo lascia invariato il limite degli altri modi | Equivalente · `adaptive_no_config_and_mode_mismatch_match_original_oracle` |

## ConcurrencyBudgetAllocatorTest

Tutti i casi sono esercitati da `allocator_matches_original_oracle`.

| Metodo Java | Invariante | Riga dell'oracolo |
| --- | --- | --- |
| `everyone_gets_what_they_asked_for_when_the_budget_covers_it` | Budget sufficiente soddisfa ciascuna domanda | `ample` |
| `the_budget_is_never_exceeded` | Con minimi sostenibili, il totale dei grant resta nel budget | `equal` |
| `a_modest_function_is_not_cut_to_pay_for_a_greedy_one` | Una domanda piccola rimane soddisfatta | `small_preserved` |
| `what_a_modest_function_leaves_is_redistributed_rather_than_idled` | Il residuo torna ai richiedenti non soddisfatti | `redistribute` |
| `weight_decides_the_split_when_there_is_not_enough_for_everyone` | I pesi governano la ripartizione | `weighted` |
| `floors_are_honoured_before_anything_is_shared_out` | Si assegnano prima i minimi | `floors` |
| `a_budget_smaller_than_the_floors_still_lets_every_function_serve` | I minimi conservano capacità anche sotto budget insufficiente | `under_floors` |
| `an_empty_platform_allocates_nothing` | Nessuna domanda produce nessun grant | `empty` |
| `a_budget_that_divides_unevenly_is_still_fully_used` | Arrotondamento senza lasciare risorse inutilizzate | `rounding_abc`, `rounding_cba` |

## SloDemandEstimatorTest

Tutti i casi di domanda sono confrontati in `slo_matches_original_oracle`.

| Metodo Java | Invariante | Osservazione Rust |
| --- | --- | --- |
| `asks_for_more_while_the_function_is_inside_its_slo` | La domanda cresce con margine SLO | Ramp up nel gruppo `gradient` |
| `asks_for_less_once_the_slo_is_actually_being_broken` | La domanda scende oltre lo SLO | Gruppo `gradient`, più riduzione nel gruppo `knee` |
| `one_slow_interval_cannot_collapse_the_limit` | Un intervallo lento non azzera la domanda | Righe di degrado e limiti del gruppo `gradient` |
| `an_interval_with_no_completions_changes_nothing` | Nessun throughput osservato lascia invariata la domanda | `zero_throughput_keeps_limit` |
| `never_asks_for_more_than_the_function_was_registered_to_allow` | Il tetto di registrazione è vincolante | `configured_ceiling_wins` |
| `steps_from_what_it_was_granted_rather_than_what_it_asked_for` | Il feedback usa il grant effettivo | Gruppo `grant_feedback` |
| `carries_the_weight_the_function_declared` | Il peso dichiarato accompagna la domanda | `weight_preserved` |
| `stops_growing_once_more_concurrency_stops_buying_completions` | Un aumento senza ritorno di throughput arresta la crescita | Gruppo `knee` |
| `keeps_growing_while_the_extra_concurrency_is_still_buying_completions` | La domanda continua a crescere con throughput crescente | Gruppo `knee` |
| `an_slo_breach_shrinks_the_ask_whatever_the_throughput_argument_says` | Il mancato rispetto dello SLO forza la riduzione | `knee_shrink_no_extreme_update` con campione di latenza sopra SLO |

## BudgetedConcurrencyControllerTest

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `the_limits_never_add_up_to_more_than_the_budget` | Ciclo con un unico budget e minimi sostenibili | Portato · `budgeted_functions_compete_for_one_budget_and_publish_the_grants` alimenta due domande con lease e campioni di servizio distinti e osserva 10 slot per funzione con budget 20. Il totale è verificato a ogni ciclo. |
| `a_stricter_slo_is_served_before_a_looser_one_when_the_budget_is_short` | Due funzioni con lo stesso target di latenza e pesi diversi competono per lo stesso budget | Portato · la stessa prova usa target 50 ms, campioni di 5 ms e pesi 4 e 1. Dopo cinque intervalli osserva grant 13 e 3 con budget 16. |
| `every_function_keeps_a_limit_it_can_serve_with` | I minimi per funzione sono tutelati | Equivalente nella formula · `allocator_matches_original_oracle`, righe `floors` e `under_floors` |
| `publishes_the_mode_so_the_limit_can_be_attributed` | La modalità compare nelle metriche della decisione | Equivalente · `advanced_metrics_cover_all_five_modes_and_are_lazy` verifica il label BUDGETED |
| `a_function_that_slows_down_gives_room_back_to_the_others` | Una funzione lenta cede capacità e il grant della funzione sana non diminuisce | Portato · `budgeted_slowdown_reallocates_capacity_to_the_healthy_function` passa da 6/6 a 5/6 al tasso Java e da 12/12 a 9/15 quando il budget è saturo. La latenza sale da 20 a 600 ms per una sola funzione. |

## SojournConcurrencyControllerTest

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `a_filling_queue_raises_the_limit_whatever_the_latency_arithmetic_prefers` | La pressione della coda può alzare il limite | Equivalente · `sojourn_matches_original_oracle` e `real_queue_pressure_raises_sojourn_limit_without_completions` |
| `a_quiet_queue_gets_only_what_the_load_needs` | Una coda calma riceve il limite richiesto dal carico | Equivalente nella formula · `sojourn_matches_original_oracle`, riga `idle_no_pressure` |
| `the_limit_follows_littles_law_on_the_load_it_expects` | Throughput previsto e orizzonte determinano la domanda | Equivalente nella formula · `sojourn_matches_original_oracle`, riga `predicted_throughput` |
| `a_falling_load_is_not_credited_to_the_controller` | Il calo di carico non viene attribuito al controller | Equivalente nella formula · `forecast_matches_original_oracle` e `sojourn_matches_original_oracle` |
| `a_broken_promise_drains_the_backlog_harder` | Il mancato rispetto del target accelera il drenaggio | Equivalente · `sojourn_matches_original_oracle`, righe `outside_target_shorter_horizon` e `outside_target_horizon_one` |
| `an_interval_that_completed_nothing_still_honours_the_admission_guard` | La guardia di ammissione funziona senza campioni completati | Equivalente · `real_queue_pressure_raises_sojourn_limit_without_completions` |
| `it_never_leaves_the_window_it_was_given` | Il limite rimane nell'intervallo ammesso | Equivalente · `sojourn_matches_original_oracle` e regressione D22 `sojourn_d22_clips_minimum_to_configured_ceiling_before_maximum` |
| `the_ceiling_is_the_configured_concurrency_when_no_maximum_is_set` | Senza massimo specifico vale il tetto configurato | Equivalente · `sojourn_matches_original_oracle`, righe `bounds_ceiling_6` e `bounds_ceiling_5` |
| `it_publishes_the_mode_so_the_limit_can_be_attributed` | La modalità SOJOURN è esposta | Equivalente · `advanced_metrics_cover_all_five_modes_and_are_lazy` |
| `a_removed_function_leaves_no_forecast_behind` | La rimozione cancella lo stato del controller | Equivalente per composizione · `sojourn_matches_original_oracle`, gruppo `isolation`, e `retirement_drops_decision_and_state_and_replacement_starts_empty` |

## Wiring, governor e limiti del porting

| Metodo o regola Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `ConcurrencyControlConfigurationTest.configurationRunsAfterEitherQueueProvider` | Il governor usa l'autorità della coda scelta all'avvio | Equivalente per composizione · `raising_the_configured_ceiling_dispatches_already_queued_work` usa entrambi i profili di coda nella composizione combinata. Il grafo Cargo vincola la scelta delle feature |
| `ConcurrencyControlConfigurationTest.configurationClassCanBeLoadedWithoutProviderBeans` | Il controller può funzionare senza provider di deployment | Equivalente di prodotto · `real_timer_growth_reaches_adaptive_target_three` parte con la coda e nessun provider gestito. Il caricamento della classe Spring è specifico Java |
| `ConcurrencyControlModuleTest.modulePublishesItsAutoConfiguration` | Il modulo è disponibile nella composizione che lo seleziona | Equivalente di prodotto · `advanced_metrics_cover_all_five_modes_and_are_lazy` verifica l'attivazione dopo l'avvio. Il file di auto-configurazione Spring è specifico Java |
| `ConcurrencyControlModuleTest.propertiesBindFromConfiguration` | Le proprietà del controller arrivano alla configurazione effettiva | Equivalente · `concurrency_control_properties_match_the_java_binder_defaults` |
| `ConcurrencyGovernorE2eTest.governorThrottlesTheQueueConcurrencyLimitOfARegisteredFunction` | La decisione del governor limita la coda e i gauge spariscono alla rimozione | Rafforzato · `raising_the_configured_ceiling_dispatches_already_queued_work` osserva due POST fisici, la terza richiesta pendente, il label statico e la rimozione dei gauge |
| `ConcurrencyGovernorE2eTest.raisingTheConfiguredCeilingAtRuntimeUnblocksTheGovernor` | Aumentare il tetto via PATCH sblocca il dispatch | Portato · la stessa prova verifica decisione effettiva da 2 a 4, quattro lease fisici mentre il backend è bloccato e una quinta richiesta ancora in coda |
| `ConcurrencyGovernorE2eTest.budgetedFunctionsShareOneBudgetInsteadOfCompetingForTheSameCores` | Due funzioni governate condividono il budget | Portato · `budgeted_functions_compete_for_one_budget_and_publish_the_grants` registra due funzioni via router HTTP, esegue il ciclo e legge i gauge via Prometheus. Con budget 10 entrambi i limiti sono 5. Ogni funzione ammette cinque lease e rifiuta la sesta. |
| `ConcurrencyGovernorTest.dividesTheLimitAcrossTheReadyReplicasOfAManagedFunction` | Il governor riceve il numero di repliche pronte dal provider | Portato · `static_governor_uses_ready_replicas_and_skips_a_failed_observation` osserva tre repliche sane dalla fixture Kubernetes. Con target 2 e tetto 8, il governor applica 6. |
| `ConcurrencyGovernorTest.skipsAFunctionWithoutAReplicaReadingRatherThanGoverningItAsZeroReplicas` | Senza osservazione del provider si salta il ciclo per la funzione gestita | Portato · la stessa prova trattiene il GET dell’altra funzione e osserva la chiusura del socket alla scadenza. La funzione senza lettura conserva il limite corrente di 8 e resta priva di una decisione STATIC. |
| `ConcurrencyGovernorTest.governsFunctionsThatHaveNoManagedDeployment` | EXTERNAL e LOCAL possono ricevere decisioni | Equivalente · `advanced_metrics_cover_all_five_modes_and_are_lazy` con LOCAL e `real_timer_growth_reaches_adaptive_target_three` con EXTERNAL |
| `ConcurrencyGovernorTest.runsWithoutAnyDeploymentBackend` | L'assenza del provider non impedisce il ciclo | Equivalente · stesse prove HTTP |
| `ConcurrencyGovernorTest.feedsTheObservedServiceTimeToTheAdaptiveController` | ADAPTIVE consuma i campioni di servizio | Equivalente · `real_timer_growth_reaches_adaptive_target_three` verifica il campione reale e l'aumento. `govern_once` passa esplicitamente la serie service |
| `ConcurrencyGovernorTest.keepsGoingWhenOneFunctionFails` | Il mancato aggiornamento di una funzione non blocca le altre | Portato · `static_governor_uses_ready_replicas_and_skips_a_failed_observation` nello stesso ciclo salta la funzione illeggibile e pubblica il limite di 6 per quella sana. |
| `ConcurrencyGovernorTest.budgetedFunctionsAreDecidedTogetherRatherThanOneAtATime` | Le domande budgeted vengono accumulate e decise insieme | Equivalente al confine del governor · `budgeted_functions_compete_for_one_budget_and_publish_the_grants` esercita domande combinate che superano il budget e verifica il limite pubblicato per entrambe. |
| `ConcurrencyGovernorTest.theOtherModesAreUntouchedByTheBudget` | Il budget comune riguarda solo BUDGETED | Equivalente per composizione · `govern_once` aggiunge solo BUDGETED alle domande. `advanced_metrics_cover_all_five_modes_and_are_lazy` verifica i target degli altri modi nello stesso processo |
| `ConcurrencyGovernorTest.feedsTheEndToEndTimerToTheSojournController` | SOJOURN riceve end-to-end oltre a service e coda | Portato al confine del governor · `sojourn_governor_distinguishes_end_to_end_time_from_service_at_equal_backlog` accoda 80 richieste per funzione via router HTTP, registra campioni a parità di servizio e ottiene un limite maggiore quando il tempo totale passa da 60 a 400 ms. |
| `ConcurrencyGovernorTest.removalCannotBeOvertakenByAnAlreadySampledControlCycle` | Una decisione già calcolata non può riattivare la vecchia generazione | Equivalente · `stale_controller_grants_cannot_repopulate_a_retired_or_replaced_generation` trattiene un lease e prova il grant obsoleto prima e dopo la sostituzione |
| `ObservationBoundaryTest.governorCannotRegisterOrMutateInvocationMeters` | Il governor legge valori prodotti dall'invocazione | Equivalente per struttura · `govern_once` usa snapshot di capacità per leggere e i metodi dei controller per decidere. Il controllo Java sui tipi Micrometer è specifico dell'adattatore |
| `SojournRetryTimeoutMixTest.aMixOfRetriesAndTimeouts_drivesTheSojournLimitAboveFastSuccessesAlone` | Retry e timeout modificano il sojourn osservato e quindi il limite | Portato per composizione · la prova del governor registra 40 successi dopo retry e 20 timeout senza tentativo osservato al confine dei timer. Verifica più capacità con lo stesso servizio, conteggio terminale e backlog. I test HTTP `retry_after_keeps_the_long_waiter_and_replays_its_success`, `sync_queue_retry_after_keeps_the_long_waiter_and_replays_its_success` e `queue_expiry_records_terminal_timers_without_active_attempt_timers` verificano separatamente la produzione dei campioni. |
| `SyncConcurrencyControlE2eTest.governorUpdatesTheSharedSyncCapacityState` | Il gateway sync usa lo stesso limite aggiornato dal governor | Portato · `raising_the_configured_ceiling_dispatches_already_queued_work` esercita anche il profilo SyncQueue e osserva lo sblocco al backend |
| `ArchitectureTest.does_not_depend_on_other_modules` | Isolamento dei confini di modulo | Equivalente per il contratto Rust · la regola `concurrency-policy-boundary` protegge il modulo delle formule e la direzione verso il governor. Il governor condivide gli owner Rust come dichiarato nel contratto |
| `ArchitectureTest.does_not_depend_on_core_implementations` | Le formule consumano contratti e valori | Equivalente per il contratto Rust · la stessa regola blocca dipendenze della policy verso orchestrazione e capacità. Il task di composizione usa direttamente gli owner e la regola copre il confine dichiarato, per i file e i riferimenti elencati |

## Riproduzione locale

```sh
./gradlew --offline -PjavaVersion=25 :control-plane-modules:concurrency-control:test
./gradlew --offline -PjavaVersion=25 \
  -PcontrolPlaneModules=async-queue,concurrency-control,runtime-config \
  :control-plane-modules:concurrency-control:test
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features async-queue,sync-queue,concurrency-control --lib concurrency
for queues in async-queue sync-queue async-queue,sync-queue; do
  cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
    --features "$queues,concurrency-control" --test m3_concurrency_control
done
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,sync-queue,concurrency-control \
  --lib static_governor_uses_the_ready_managed_replica_count -- --ignored --nocapture
```
