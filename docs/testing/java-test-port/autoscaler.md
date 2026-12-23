# Autoscaler

Sono classificati 77 metodi Java di quattordici classi e due regole ArchUnit.
La baseline ha eseguito 85 casi, incluse le sette varianti del test che
interrompe la finestra di inattività. Il worker Rust possiede campioni e
temporizzazioni per generazione. Il catalogo autorizza le modifiche, il
provider possiede la readiness e il registro di capacità protegge i lease.

Le nuove prove usano il calcolatore reale con tempo controllato e due
funzioni Kubernetes su loopback. La seconda lettura della funzione
illeggibile conferma che il worker ha superato il primo 403. La funzione sana produce il solo aggiornamento
di scala e passa da uno a due. Il test è
`autoscaler_skips_an_unreadable_deployment_and_scales_its_healthy_sibling`.
La [scheda resolver](resolver-scaling-difference.md) tratta i default
DEPLOYMENT. La [regola architetturale](../../architecture/source-rules.md)
per il calcolatore riguarda il sorgente, con i confini descritti nella regola.

## AutoscalerConfigurationTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `theScalerStartsWhenAQueueProviderSuppliesWorkloadMetrics` | A coda attiva il worker consuma osservazioni | Equivalente al confine del binario con sync queue nella prova dei gauge. |

## ColdStartTrackerTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `isPotentialColdStart_returnsFalse_whenNoScaleUpRecorded` | Senza crescita registrata il tracker Java restituisce falso | Escluso. Questo helper Java non ha lettori di produzione per la sua classificazione. |
| `isPotentialColdStart_returnsTrue_afterScaleUpFromZero` | Lo scale-up da zero marca il tracker | Escluso per lo stesso motivo. Il wake-up operativo resta coperto dalle prove del binario. |
| `isPotentialColdStart_returnsFalse_afterScaleUpFromNonZero` | Lo scale-up da un valore positivo non marca il tracker | Escluso per lo stesso motivo. La prova su due deployment esercita la crescita positiva. |
| `isPotentialColdStart_differentFunctions_areIndependent` | Le storie del tracker sono indipendenti per funzione | Escluso per lo stesso motivo. Le transizioni di wake Rust sono possedute dalla generazione. |

## InternalScalerBranchTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `scalingLoop_registryFailure_isHandledWithoutThrowing` | Un accesso fallito al registro non termina il loop | Specifico dell’eccezione iniettata nel registro Java. In Rust la lettura usa un mutex con recupero della guardia; il fallimento di un provider è verificato separatamente. |
| `scalingLoop_functionFailure_doesNotBlockOtherFunctions` | Il fallimento di un target lascia proseguire i fratelli | Portato dalla prova su due deployment. |
| `scalingLoop_scaleUpCooldown_preventsSecondScaleUp` | Un secondo aumento attende il cooldown | Equivalente in autoscaler_respects_progress_and_success_cooldowns, bordo 29/30 s. |
| `scalingLoop_scaleDownCooldown_preventsSecondScaleDown` | Una seconda riduzione attende il cooldown | Equivalente nella stessa prova, bordo 59/60 s. |
| `scalingLoop_blankOrInvalidTarget_usesDefaultTarget` | Target vuoto o non numerico usa il fallback | Equivalente in matches_java_blank_and_invalid_target_evidence. |
| `scalingDecisionCalculator_usesMaxMetricRatioAndClampsReplicas` | Il calcolo usa il rapporto massimo e poi i limiti | Equivalente in uses_the_largest_metric_ratio_not_a_sum e keeps_raw_recommendation_separate_from_clamped_answer. |
| `cooldownTracker_blocksImmediateRepeatScaleUpUntilReset` | Il cooldown dell’aumento si azzera con lo stato | Portato per la decisione di scale-up. `autoscaler_removes_rollout_history_and_cooldowns_before_name_reuse` verifica il rifiuto nell’owner vecchio e l’aumento immediatamente ammissibile nella nuova generazione. |

## InternalScalerDesiredVsReadyRegressionTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `ongoingRolloutWithStablePressure_shouldNeverReduceTheAlreadyCommandedTarget` | Il rollout in corso mantiene il target già richiesto a pressione stabile | Portato da progressive_rollout_holds_the_commanded_target_until_load_actually_drops. |

## InternalScalerResilienceTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `scalingLoop_continuesWhenOneFunctionHasInvalidMetricTarget` | Fallback per target invalido senza fermare le altre funzioni | Portato. `autoscaler_skips_an_unreadable_deployment_and_scales_its_healthy_sibling` usa prenotazioni reali di coda. Il target nullo usa il fallback 50 e resta a una replica. La funzione sana riceve l’unica scrittura con target 3. La terza funzione ha una lettura Kubernetes fallita e resta esclusa dalle decisioni. |
| `scalingLoop_skipsAFunctionWithoutAReplicaReadingInsteadOfTreatingItAsZeroReplicas` | Una lettura indisponibile non viene trattata come zero | Portato dalla prova su due deployment, con due GET osservate e soltanto una scrittura sulla funzione sana. |
| `scalingLoop_skipsAFunctionWhoseObservationThrowsInsteadOfBlockingTheLoop` | Un errore del provider non blocca il ciclo | Portato al confine HTTP dalla stessa prova. Il throw del collaboratore Java è specifico dell’adattatore. |

## InternalScalerTargetAwareScalingTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `midRolloutRecommendation_doesNotWalkBackTheAlreadyRequestedTarget` | Una raccomandazione calcolata sui soli ready non riduce il target di un rollout attivo | Portato da progressive_rollout_holds_the_commanded_target_until_load_actually_drops. |
| `slowStartup_readyAdvancing_keepsTheHigherTargetAcrossProgressWindows` | Le repliche che continuano ad arrivare riavviano la finestra | Portato dalla stessa prova, con campioni a 0, 61 e 122 secondi. |
| `wakeUpWithAnEmptyRpsInterval_requiresAQuietWindowBeforeReturningToZero` | Un campione RPS vuoto dopo wake non spegne subito | Equivalente per composizione tra autoscaler_restarts_the_zero_window_when_work_arrives e binary_kubernetes_scale_zero_round_trip. |
| `interruptedQuietWindow_mustStartAgain` | Il lavoro che interrompe l’inattività azzera il timer | Portato per composizione. `autoscaler_restarts_the_zero_window_when_work_arrives` copre le richieste pendenti. `autoscaler_restarts_quiet_window_after_load_or_already_zero_target` verifica il ritorno del carico e il target già a zero. `autoscaler_removes_rollout_history_and_cooldowns_before_name_reuse` verifica rimozione, giro senza target e nuova generazione. `autoscaler_restarts_idle_window_after_failed_observations_and_immediate_replacement` usa un 503 Kubernetes e una risposta trattenuta fino al timeout. Verifica anche il riuso del nome senza tick intermedio. I tre casi arrivano alla nuova decisione di scale-to-zero e controllano l’assenza di mutazioni premature sul provider. |
| `workArrivingBeforeTheDownscaleCallback_blocksZeroAndRestartsTheWindow` | Lavoro nuovo dopo l’osservazione blocca la scrittura verso zero | Equivalente per composizione tra la prova Docker sul lease e la prova di reset del timer. |
| `zeroMutationExcludesNewDispatchLeasesWithoutBlockingOtherFunctions` | Una mutazione verso zero esclude nuovi lease per la sola funzione interessata | Portato al confine del commit Docker. `autoscaler_fences_wake_up_and_scale_to_zero_against_live_work` trattiene il salvataggio dello zero. Nel medesimo registro di capacità, il lease della generazione attiva di `echo` viene rifiutato, mentre la generazione già registrata di `other` acquisisce il proprio lease. |
| `dispatchAcquiredAfterTheMetricCheckPreventsZero` | Un lease effettivo prevale sul campione vuoto | Equivalente in autoscaler_fences_wake_up_and_scale_to_zero_against_live_work. |
| `stuckReplicas_doNotBlockAGenuineLoadDrivenDownscale` | Un calo di domanda permette di ridurre anche durante il rollout | Equivalente per composizione. La nuova prova verifica una riduzione positiva, la finestra di inattività copre separatamente il passaggio a zero. |
| `stuckRollout_isReconciledDownAfterTheProgressWindow` | Un rollout fermo permette di ridurre dopo la finestra | Equivalente in autoscaler_respects_progress_and_success_cooldowns. |
| `concurrentRemoval_doesNotThrowWhenSetReplicasReturnsFalse` | La rimozione concorrente rende obsoleta la mutazione | Equivalente al confine del catalogo in autoscaler_rejects_stale_catalog_observations_before_writing. |
| `downscaleEvaluatedForAnOldGenerationCannotMutateItsReplacement` | Un’osservazione vecchia non modifica la funzione sostitutiva | Equivalente nel catalogo; retired_generation_cannot_publish_scaling_gauges_for_its_replacement copre la pubblicazione. |
| `removeFunctionState_resetsLackOfProgressForARecreatedFunction` | Una nuova generazione ha una finestra di progresso nuova | Portato al confine del worker. `autoscaler_removes_rollout_history_and_cooldowns_before_name_reuse` rimuove e registra nuovamente lo stesso nome nel registry reale. Il primo campione della nuova generazione apre una nuova finestra anche se la generazione precedente era già in stallo. |

## InternalScalerTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `scalingLoop_scalesUpWhenMetricExceedsTarget` | Carico sopra target produce aumento | Equivalente per composizione tra real_internal_metric_targets_produce_expected_recommendations e la prova binaria dei gauge. |
| `scalingLoop_ignoresFunctionsWithHpaStrategy` | Il worker ignora strategia HPA | Portato in `deployment_scaling_defaults_make_omitted_and_partial_configs_autoscale_targets`. |
| `scalingLoop_ignoresFunctionsWithNoneStrategy` | Il worker ignora strategia NONE | Portato nella stessa prova. |
| `scalingLoop_ignoresFunctionsWithoutScalingConfig` | Config assente senza default risolti non è candidata | Il resolver applica i default prima della selezione. `deployment_scaling_defaults_make_omitted_and_partial_configs_autoscale_targets` verifica che una nuova registrazione DEPLOYMENT senza configurazione diventi candidata. |
| `scalingLoop_ignoresNonDeploymentFunctions` | Solo DEPLOYMENT disponibile entra tra i candidati | Portato nella stessa prova con il caso LOCAL e strategia INTERNAL. |
| `scalingLoop_doesNotScaleWhenMetricMatchesTarget` | Raccomandazione uguale al desiderato non genera una scrittura | Equivalente per composizione tra matches_java_calculator_evidence e FunctionScaling::should_apply. |
| `scalingLoop_clampsToMaxReplicas` | Raccomandazione alta rispetta il tetto | Equivalente in keeps_raw_recommendation_separate_from_clamped_answer. |
| `scalingLoop_scalesFromZeroWhenLoadPresent` | Il carico può riportare la funzione a una replica | Equivalente in binary_kubernetes_wake_up_fences_later_invocations_until_current_readiness. |
| `scalingLoop_scalesToZeroWhenNoLoad` | L’inattività consente zero dopo il periodo di quiete | Equivalente per composizione. Il round trip del binario Kubernetes resta ignorato di default perché usa il timer reale. |
| `scalingLoop_doesNotScaleDownWhileWakeUpProtectionIsActive` | La protezione wake impedisce lo scale-down | Equivalente in autoscaler_fences_wake_up_and_scale_to_zero_against_live_work. |
| `scalingLoop_scalesDownAfterWakeUpProtectionExpires` | Conclusa la protezione si può ridurre | Equivalente per composizione tra la prova Docker e il round trip Kubernetes. |
| `scalingLoop_cannotScaleDownAfterWakeUpScalesToOne` | Un wake appena concluso non viene cancellato dal vecchio campione | Equivalente nella prova Docker sul lease e la readiness. |
| `doesNotStartWithoutDeploymentCoordinator` | Nessuno scaling senza coordinatore | Equivalente al confine del prodotto per il core senza feature e i target ammissibili. Il worker Rust vive nella composizione con provider; il wiring Spring è specifico Java. |
| `removeFunctionState_clearsScaleCooldownsForRecreatedFunction` | Il nuovo owner non eredita il cooldown | Portato per la decisione di scale-up. `autoscaler_removes_rollout_history_and_cooldowns_before_name_reuse` verifica che lo stesso aumento bloccato dal cooldown del vecchio owner sia consentito al nuovo owner. La prova si ferma prima della scrittura al provider. |

## ObservationBoundaryTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `observationReaderCannotRegisterOrMutateInvocationMeters` | L’osservatore legge valori del runtime senza scrivere meter | Equivalente strutturale. ScalingObservation::read riceve uno snapshot e il numero di riserve, senza dipendenza dall’exporter. |

## ScalingDecisionMetricsTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `aCappedDecisionIsDistinguishableFromAMetricThatStoppedRising` | Raccomandazione grezza e cap sono distinti | Equivalente in keeps_raw_recommendation_separate_from_clamped_answer e nella prova HTTP dei gauge. |
| `anUncappedDecisionReportsNoLimit` | Il flag limitato è spento se i due valori coincidono | Equivalente in matches_java_calculator_evidence e ScalingDecision::limited. |
| `theRatioSurvivesAsMilliUnitsRatherThanBeingRoundedAway` | Il rapporto è visibile in milliunità | Equivalente nella prova HTTP, con verifica oltre i32. |
| `recordingTwiceUpdatesInPlaceRatherThanRegisteringAgain` | Si aggiorna la stessa decisione corrente | Equivalente per ownership nella generazione. Il registro Micrometer è specifico Java. |
| `removingAFunctionTakesItsGaugesWithIt` | Rimuovere la funzione elimina le serie | Equivalente in binary_kubernetes_autoscaler_exports_wide_ratio_and_retires_gauges. |

## ScalingMetricsReaderTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `ScalingMetricsReaderTest.configurationRunsAfterEitherQueueProvider` | Il reader si collega alla coda selezionata | Equivalente per composizione tramite QueueRuntime::reserved_counts. L’ordine delle annotazioni Spring è specifico Java. |
| `pendingWorkIncludesBothQueuedAndExecutingRequests` | Coda e lavoro attivo impediscono zero | Equivalente per composizione tra il campionatore e la prova Docker sul lease. |
| `readMetric_queueDepth` | La profondità alimenta il campione | Equivalente in scaling_observations_follow_the_active_generation_and_dispatch_counter. |
| `readMetric_queueDepth_returnsZeroWhenQueueNotFound` | Senza ticket la profondità è zero | Equivalente nella stessa prova. |
| `readMetric_inFlight` | I lease attivi alimentano in_flight | Equivalente nella stessa prova con lease reale. |
| `readMetric_unknownType_returnsZero` | Tipo di metrica sconosciuto non contribuisce | Equivalente in matches_java_calculator_evidence. |
| `readMetric_rps_canBeUnitTestedWithAWorkloadSourceStub` | RPS controllabile con osservazioni iniettate | Equivalente in scaling_observations_follow_the_active_generation_and_dispatch_counter. |
| `readMetric_rps_usesPerIntervalDeltaInsteadOfCumulativeCounter` | RPS usa il delta del contatore e del tempo | Equivalente nella stessa prova su due intervalli. |
| `rpsDoesNotRecreateRemovedMetersOrCompareDifferentGenerations` | RPS non compara generazioni e non ricrea meter | Equivalente nella stessa prova, anche con un contatore nuovo più alto. |

## ScalingProgressTrackerTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `rolloutCaughtUp_isNotStuckAndClearsState` | Un rollout giunto a target cancella la finestra | Portato. `caught_up_rollout_starts_a_fresh_window_if_readiness_regresses` fa prima scadere la finestra, poi completa il rollout. Una nuova regressione allo stesso target resta in attesa fino alla scadenza della nuova finestra. |
| `readyAdvancing_towardTarget_isNeverStuck` | Ready in crescita mantengono vivo il rollout | Equivalente in progressive_rollout_holds_the_commanded_target_until_load_actually_drops. |
| `noProgressWithinWindow_isNotYetStuck` | Prima della scadenza si attende | Equivalente in autoscaler_respects_progress_and_success_cooldowns. |
| `noProgressBeyondWindow_isStuck` | Dopo la scadenza si riconcilia | Equivalente nella stessa prova. |
| `newRequestedTarget_resetsTheWindow` | Cambio del target richiesto riavvia l’attesa | Portato. `changing_commanded_target_restarts_the_rollout_window_without_readiness_progress` cambia il target durante lo stallo senza migliorare la readiness e verifica il limite esatto dei nuovi 60 secondi. |
| `clear_removesState` | Ritiro della funzione libera la storia | Portato al confine del worker. `autoscaler_removes_rollout_history_and_cooldowns_before_name_reuse` verifica che il giro senza la funzione elimini lo stato e che la generazione successiva riparta con una finestra nuova. |

## ScalingPropertiesTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `pollIntervalMsOrDefault_nullReturnsDefault` | Intervallo assente usa il default | Equivalente per configurazione, default 5 s. |
| `pollIntervalMsOrDefault_zeroReturnsDefault` | Intervallo zero usa il default Java | Equivalente nel binder tramite il parser positivo condiviso. |
| `pollIntervalMsOrDefault_positiveReturnsValue` | Intervallo positivo viene conservato | Equivalente nel binder, stesso percorso. |
| `defaultMinReplicasOrDefault_nullReturnsDefault` | Minimo assente usa il valore predefinito | Equivalente nel calcolatore in absent_replica_bounds_use_resolver_defaults. |
| `defaultMinReplicasOrDefault_zeroReturnsDefault` | Minimo globale zero viene normalizzato in Java | Divario di binding verificato. Il calcolatore Rust usa 1 se manca il limite della funzione. Il parser rifiuta la proprietà globale Java con valore zero. Lo zero per funzione abilita scale-to-zero. |
| `defaultMinReplicasOrDefault_positiveReturnsValue` | Minimo globale positivo viene propagato | Divario verificato da `autoscaler_binds_poll_interval_and_rejects_global_replica_bounds`. Il parser Rust rifiuta la proprietà globale positiva sia da CLI sia da variabile d’ambiente. |
| `defaultMaxReplicasOrDefault_nullReturnsDefault` | Massimo assente usa il valore predefinito | Equivalente nel calcolatore in absent_replica_bounds_use_resolver_defaults. |
| `defaultMaxReplicasOrDefault_zeroReturnsDefault` | Massimo globale zero viene normalizzato in Java | Divario di binding verificato. Il calcolatore Rust usa 10 se manca il limite della funzione. Il parser rifiuta la proprietà globale Java con valore zero. |
| `defaultMaxReplicasOrDefault_positiveReturnsValue` | Massimo globale positivo viene propagato | Divario verificato da `autoscaler_binds_poll_interval_and_rejects_global_replica_bounds`. Il parser Rust rifiuta la proprietà globale positiva sia da CLI sia da variabile d’ambiente. |
| `ScalingPropertiesTest.propertiesBindFromConfiguration` | Le tre proprietà sono lette da configurazione | Parità del polling e divario sui limiti globali verificati al parser. Rust accetta 250 ms e applica 5 s con intervallo omesso o zero. Rifiuta entrambi i limiti globali anche nel profilo con autoscaler. Il messaggio di rifiuto usa ancora la descrizione del profilo core. |

## TargetLoadMetricsBranchTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `update_ignoresInvalidInputsAndUnknownMetricType` | Input invalido non registra la serie di target | Equivalente · `target_load_follows_the_java_type_and_parse_rules` verifica che un tipo sconosciuto non registri la serie. |
| `update_invalidTargetFallsBackToZero_andSupportsCpuType` | CPU e fallback zero su target invalido | Equivalente · la stessa prova verifica il tipo CPU e lo zero per un target non intero. |
| `remove_nullFunctionName_isNoOp` | Rimozione nulla della serie è inerte | Specifico dell’API Java. In Rust la serie deriva dalle funzioni registrate a ogni scrape. |

## TargetLoadMetricsTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `update_registersGaugePerScalingType_andRemoveCleansUp` | Una serie per tipo di scaling segue registrazione e rimozione | Equivalente · la stessa prova verifica una serie per tipo. La rimozione della funzione toglie la serie, perché deriva dal registro. |

## ArchitectureTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `does_not_depend_on_other_modules` | Isolamento del modulo | Equivalente per il confine Rust delle formule. numeric-leaf-boundary separa la decisione dagli owner interni; il worker appartiene alla composizione. |
| `does_not_depend_on_core_implementations` | Il calcolo dipende da valori, non dall’orchestrazione | Equivalente per il contratto Rust in numeric-leaf-boundary, con i riferimenti e i file specificati nelle regole versionate. |

## Riproduzione locale

```sh
./gradlew --offline -PjavaVersion=25 :control-plane-modules:autoscaler:test
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue --lib autoscaler
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue --lib scaling
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue --test catalog_restart -- \
  binary_kubernetes_autoscaler_exports_wide_ratio_and_retires_gauges
```
