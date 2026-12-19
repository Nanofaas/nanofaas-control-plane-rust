# Motore di scheduling della libreria execution-runtime

Il package Java `it.unimib.datai.nanofaas.execution` contiene 171
metodi annotati. La baseline locale ha eseguito 210 invocazioni in
19 suite. La scheda classifica tutti i 171 metodi e indica le
coperture parziali e gli scostamenti ancora aperti.

## Ticket e pending store

| Caso Java · `SchedulingTicketTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `ticketHasNoPayloadAndKeepsAttemptIdentity` | Il ticket identifica tentativo e tempi. Il payload ha un proprietario separato | Equivalente · `ticket_preserves_timing_and_rejects_negative_sequence` e `non_clone_payload_survives_offer_claim_commit_and_snapshots_until_returned_entry_drops`. Il tipo `SchedulingTicket` Rust non contiene un payload |
| `ticketAcceptsNullQueueDeadlineButNotNullNotBefore` | Il termine della coda è facoltativo e il tempo di eleggibilità è obbligatorio | Equivalente per tipo · il termine è `Option<Instant>` e il tempo richiesto è `Instant`. `ticket_preserves_timing_and_rejects_negative_sequence` esercita i dati di timing |
| `ticketRejectsNullIdGenerationOrEnqueuedAt` | Un ticket non può essere privo delle identità o del tempo di ingresso | Specifico delle referenze nullable JVM. I parametri Rust sono valori obbligatori |
| `ticketRejectsNegativeSequence` | Il costruttore rifiuta sequenze di ammissione negative | Equivalente · `ticket_preserves_timing_and_rejects_negative_sequence` |
| `ticketIdRejectsBlankExecutionIdOrNonPositiveAttempt` | Il ticket rifiuta ID vuoti e tentativi non positivi | Equivalente · `ticket_id_uses_java_is_blank_not_rust_trim` esercita anche i casi Unicode. Il valore `null` è escluso dal tipo Rust |
| `schedulerSelectionCopiesAvailableList` | La lista delle strategie restituite non è mutabile da chi la legge | Specifico della lista Java mutabile. Rust costruisce il report da due identificatori di una enum chiusa |
| `schedulerSelectionRejectsNulls` | Strategia attiva e lista sono sempre disponibili nel report | Specifico delle referenze JVM. La prova pubblica `scheduler_switches_both_ways_and_null_is_a_validation_failure` verifica il report e il rifiuto della configurazione nulla |

| Caso Java · `PendingWorkStoreTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `claimStillConsumesItsQueueReservation` | Il claim provvisorio non liberi il posto della coda | Equivalente · `claim_still_consumes_its_queue_reservation` |
| `duplicateOfferOfSameTicketIdIsRejected` | Un duplicato non sostituisce la richiesta originale | Equivalente · `duplicate_offer_is_rejected_in_every_phase_without_replacing_the_first_payload` |
| `removeDuringClaimDropsEntryAndReturnsIt` | La rimozione durante il claim restituisce il payload e libera il posto | Equivalente · `remove_during_claim_returns_the_owned_entry_and_releases_its_reservation` |
| `doubleAbortIsHarmless` | Un abort ripetuto lascia una sola richiesta pending | Equivalente · `abort_reverses_only_a_claim_and_repeated_abort_is_harmless` |
| `commitWithoutClaimThrows` | Un commit senza claim fallisce e lascia invariato il lavoro | Equivalente · `commit_without_claim_is_an_error_and_does_not_mutate`. Rust restituisce un errore invece di sollevare un'eccezione |
| `removeOfOldGenerationEntryDropsItRegardlessOfState` | Rimuovere per ticket non dipende dalla generazione corrente | Equivalente per la rimozione pending esercitata dal metodo Java · `remove_of_a_pending_entry_returns_it_and_prunes_its_function`. L'engine verifica il filtro per generazione in `remove_all_for_drops_only_that_function_and_clears_its_cap` |
| `snapshotPendingExcludesClaimedAndSubmittingAndDoesNotReleaseThem` | Lo snapshot degli elementi pending non include né altera claim e submit | Equivalente · `snapshot_pending_excludes_claimed_and_submitting_without_releasing_them` |
| `commitMovesClaimToSubmittingAndKeepsEntryAndReservation` | Il commit passa a submitting conservando payload e prenotazione | Equivalente · `commit_moves_a_claim_to_submitting_and_keeps_entry_and_reservation` |
| `removeDuringSubmittingReturnsNullAndLeavesLifecycleToOwnCancellation` | Il submit conserva l'ownership mentre è in corso | Equivalente · `remove_during_submitting_refuses_and_preserves_the_entry` |
| `finishSubmitDropsEntryAndReservation` | Il completamento del submit libera il posto | Equivalente · `finish_submit_returns_the_entry_and_releases_its_reservation` |
| `claimOnSubmittingTicketReturnsNullAndLeavesClaimedCountUnchanged` | Un ticket submitting non torna in claim | Equivalente · `claim_refuses_duplicate_claimed_and_submitting_tickets` |
| `snapshotPendingOrdersByAscendingSequenceRegardlessOfOfferOrder` | La sequenza, anziché l'ordine di inserimento, ordina il rebuild | Equivalente · `snapshots_preserve_insertion_order_and_sort_pending_by_sequence` |
| `reservationsFollowEntriesAcrossSubmitAndRepeatedSettlement` | Rilasciare una prenotazione una sola volta attraverso le transizioni di submit | Equivalente · `reservations_follow_entries_across_submit_and_repeated_settlement` |
| `removingAClaimReleasesOnlyItsOwnFunction` | La rimozione detrae solo il posto del nome proprietario | Equivalente · `removing_a_claim_releases_only_its_own_function` |
| `completedFunctionNamesDoNotAccumulate` | Non accumulare entrate vuote per nomi completati | Equivalente · `completed_function_names_do_not_accumulate` |

## Calcolo del backoff

| Caso Java · `RetryBackoffTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `doublesThenCapsWithoutShorteningAnUpstreamHint` | Crescita esponenziale fino al limite, senza anticipare Retry-After | Equivalente · `doubles_then_caps_without_shortening_an_upstream_hint`. Un istante non rappresentabile indica un retry mai dovuto |
| `rejectsInvalidDurationsAndAttemptOrdinal` | Durate positive ordinate e tentativo positivo | Equivalente · `rejects_invalid_durations_attempt_and_sample`. Durate negative e istante nullo sono esclusi dai tipi Rust |
| `tinyAndHugeDurationsStayPositiveAndBounded` | Almeno un nanosecondo, jitter sotto il limite e overflow senza wraparound | Equivalente · `tiny_delay_is_at_least_one_nanosecond`, `jitter_stays_in_the_upper_half_and_below_the_base` e `huge_duration_overflow_means_never` |
| `rejectsRandomOutsideUnitInterval` | Rifiutare i campioni casuali fuori da `[0, 1)` | Equivalente · `rejects_invalid_durations_attempt_and_sample` |

## Cambio di strategia a caldo

| Caso Java · `SchedulerEngineSwitchTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `snapshotReportsTheActiveStrategyAndEveryRegisteredId` | Lo snapshot espone strategia attiva e alternative | Equivalente · `scheduler_switches_both_ways_and_null_is_a_validation_failure` verifica la route pubblica |
| `selectionMovesToTheNewPolicyInBothDirectionsWithoutLosingPendingWork` | Passare in entrambe le direzioni conserva i ticket e adotta la nuova policy | Equivalente · `switching_both_directions_preserves_ready_delayed_and_equal_deadline_order` e `both_strategy_ordering_contracts_are_unchanged` |
| `switchingToTheAlreadyActiveStrategyIsANoOp` | Nessun rebuild, avanzamento dell'epoca o perdita di ticket su cambio nullo | Equivalente · `noop_during_acquisition_does_not_invalidate_the_claim` e `switch_refuses_10001_reserved_and_the_old_strategy_still_dispatches`, dove il no-op passa anche oltre il cap |
| `anUnknownStrategyIsRefusedBeforeAnythingIsBuilt` | Una strategia sconosciuta non cambia la selezione | Portato al confine pubblico · PATCH rifiutata con 422 e snapshot invariato in `scheduler_switches_both_ways_and_null_is_a_validation_failure`. L'engine riceve solo la enum validata |
| `aFailingIndexFactoryLeavesThePreviousStrategyActive` | Un errore di costruzione non pubblica un candidato incompleto | Specifico della factory iniettabile Java. Rust costruisce da due tipi chiusi. `switch_timeout_leaves_the_old_strategy_and_queue_whole` verifica il rollback sulla preparazione riproducibile |
| `aFailureAtTheKthAddAbortsTheSwitchAndClearsTheCandidate` | Il candidato parzialmente popolato non entra in servizio e i ticket originali restano intatti | Specifico del failure injection Java per l'errore del singolo inserimento. Rust verifica la stessa proprietà durante un timeout di rebuild |
| `aPreparationThatOutrunsItsBudgetFailsBeforeTheCommit` | Rifiutare il rebuild oltre tempo lasciando la strategia corrente | Equivalente · `switch_timeout_leaves_the_old_strategy_and_queue_whole` |
| `aPendingSetBeyondTheRebuildCapIsRefusedBeforeTheCommit` | Il limite di 10.000 prenotazioni viene controllato prima di pubblicare il nuovo indice | Equivalente · `switch_refuses_10001_reserved_and_the_old_strategy_still_dispatches` |
| `delayedWorkAndIdenticalQueueDeadlinesSurviveTheSwitch` | Conservare work differito e ordering delle deadline uguali | Equivalente · `switching_both_directions_preserves_ready_delayed_and_equal_deadline_order` |
| `aProvisionalClaimTakenBeforeTheSwitchIsReturnedToTheNewIndex` | Un claim iniziato prima del cambio torna nel nuovo indice e libera l'eventuale lease | Equivalente · `switch_during_acquire_returns_the_claim_to_the_new_index_once_and_releases_the_lease` |
| `failedLeaseAfterSwitchReturnsClaimToNewIndex` | Il rifiuto della lease dopo il commit mantiene la prenotazione nel nuovo indice | Equivalente · `switch_during_acquire_deny_restores_to_the_new_index_and_blocks_until_signal` |
| `throwingLeaseAcquisitionAfterSwitchReturnsClaimToNewIndex` | Un errore di acquisizione non perde il ticket dopo il cambio | Equivalente · `switch_during_acquire_error_restores_the_ticket_exactly_once` e `switch_during_acquire_panic_restores_the_ticket_exactly_once` |
| `aSubmittingTicketDoesNotBlockTheSwitchAndStaysOutOfTheNewIndex` | Il submit già confermato rimane al trasporto durante il cambio | Equivalente · `committed_submit_can_reenter_a_switch_and_publish_a_retry_without_losing_tracking` |
| `aConcurrentEnqueueBelongsEitherBeforeOrAfterTheSwitch` | Nessun buco di visibilità o perdita per ammissioni contemporanee al rebuild | Portato · `enqueue_and_expiry_racing_a_switch_keep_each_ticket_exactly_once` sospende il rebuild sotto il gate e sincronizza il nuovo arrivo prima di liberarlo |
| `repeatedSwitchesLeaveExactlyOneLiveIndex` | Gli switch ripetuti mantengono una sola policy pubblicata | Equivalente per gli effetti osservabili · `two_switches_away_and_back_invalidate_an_old_claim_even_when_the_strategy_matches`. Il drop dell'indice sostituito è compito dell'ownership Rust, anziché una sequenza di chiamate a `clear` |
| `failedPreparationPreservesMixedReadyAndDelayedMembership` | Un rebuild fallito non altera lavoro pronto, ritardato e tempi | Portato con timeout esplicito · `switch_timeout_leaves_the_old_strategy_and_queue_whole` verifica tre pronti e un ritardato, poi la consegna sotto la strategia originaria |
| `delayedMembershipSurvivesClockAdvanceDuringCandidateBuild` | Un ticket dovuto ma ancora nel set ritardato non diventa pronto nel rebuild | Equivalente per l'invariante · `due_but_unpromoted_delayed_tickets_are_excluded_by_delayed_membership` verifica anche che la prima promozione resti limitata a 64 |
| `switchDuringClaimWithBackwardClockKeepsOriginalDueInstant` | Ripristinare il ticket ritardato con l'istante originario se una correzione avviene durante la lease | Portato · `clock_correction_during_a_switched_claim_preserves_its_due_time` usa il clock controllato, verifica una lease restituita, nessun submit prima del limite e un solo submit alla soglia |
| `delayedBacklogCountsTowardRebuildCapBeforeSnapshot` | Una coda composta solo da ritardati conta interamente verso il cap | Portato · `delayed_only_backlog_counts_against_the_switch_rebuild_cap` rifiuta lo switch e promuove il primo ticket sotto la strategia precedente |

| Caso Java · `SchedulerSwitchRaceTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `claimThenRemoveThenCommit_ticketIsNotDispatchedAndItsCapacityIsNotLeaked` | La rimozione durante il claim impedisce il submit e restituisce la lease | Equivalente · `removal_during_lease_acquisition_releases_the_lease_without_submit` |
| `claimThenSwitchThenLeaseAcquired_leaseIsReleasedAndTheTicketReachesTheNewIndexExactlyOnce` | Un claim dell'epoca precedente non può essere confermato dopo lo switch | Equivalente · `switch_during_acquire_returns_the_claim_to_the_new_index_once_and_releases_the_lease` |
| `switchBuildThenEnqueue_lateWorkIsNeverLostOrDuplicatedAcrossTheSwitch` | Una nuova ammissione si serializza con il rebuild senza perdere né duplicare il ticket | Portato · `enqueue_and_expiry_racing_a_switch_keep_each_ticket_exactly_once` |
| `switchBuildThenDeadline_expiryIsNeitherLostNorDoubleReportedAcrossTheSwitch` | Un engine pass concorrente non perde né duplica la scadenza | Portato nella stessa prova · il clock sospende il rebuild, poi il pass consegna una sola notifica di scadenza e il lavoro pronto viene drenato |
| `switchCommitThenOldCompletionThenRetry_theRetryReachesTheNewIndexExactlyOnce` | Il completamento del vecchio submit può pubblicare un retry nel nuovo indice | Equivalente · `committed_submit_can_reenter_a_switch_and_publish_a_retry_without_losing_tracking`. Il cambio è effettuato dal submit già confermato |
| `reduceCapacityThenCommit_anAlreadyAcquiredLeaseIsHonoredAndTheReductionOnlyBlocksFutureWork` | Il tetto ridotto non revoca una lease già acquisita | Portato al motore · `lowering_capacity_after_acquire_keeps_the_lease_and_blocks_later_work` riduce il tetto da uno a zero dopo l’acquisizione e prima del commit. Il primo ticket procede, il secondo attende anche dopo la restituzione del lease e parte quando il tetto risale. |
| `aFailedPreparationNeverLetsTheTargetStrategyBecomeObservablyActive` | Un candidato fallito non sovrascrive lo snapshot attivo | Equivalente per il confine osservabile · `switch_timeout_leaves_the_old_strategy_and_queue_whole`. Il rebuild e la pubblicazione avvengono sotto il medesimo gate |
| `clientDisconnectThenCommitThenGet_getReflectsTheRealOutcomeRegardlessOfTheDisconnect` | La disconnessione del client non pregiudica la conclusione indipendente del lavoro | Copertura di composizione · `caller_disconnect_releases_waiter_without_cancelling_execution` esercita la disconnessione HTTP e `queued_sync_waiter_timeout_does_not_cancel_the_shared_execution` lo status dopo timeout del waiter. La disconnessione nella finestra prima del commit resta distinta |
| `crossFunctionTurnPerturbation_outOfBandRemovalOfAnotherFunctionExtendsThisFunctionsTurnByOne` | La rimozione fuori banda modifica il turno per-function come Java | Equivalente · `per_function_cross_function_out_of_band_removal_perturbs_turn` |
| `crossFunctionTurnPerturbation_baselineWithoutTheInterruptionRespectsTheBatchCap` | Senza rimozione fuori banda, il turno ha il limite storico | Equivalente · `review_oracle_matches_all_8_java_cases` confronta anche sequenza con e senza rimozione |

## Motore, scadenze e backoff di coda

| Caso Java · `SchedulerEngineBackoffTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `unrelatedTerminalCompletionDoesNotVisitTheBacklog` | Una conclusione estranea non visita i ticket di altre esecuzioni | Per struttura · `remove_execution` usa il lookup per ID. `removed_far_future_work_leaves_no_index_or_payload_retention` verifica la rimozione dei metadati. Il conteggio delle chiamate sullo spy dello store è Java-specifico |
| `terminalCompletionOnlyRemovesItsTicketsWithoutSnapshottingTheBacklog` | Trovare per ID di esecuzione e rimuovere soltanto i ticket relativi | Equivalente per il lifecycle · `terminal_removal_during_submit_finds_the_published_retry_and_leaves_submitting`. Il lookup per ID evita lo snapshot degli altri ticket |
| `terminalCompletionFindsRetryPublishedWhilePreviousAttemptIsSubmitting` | La fine dell'esecuzione ritrova il retry che il submit non ha ancora rilasciato | Equivalente · `terminal_removal_during_submit_finds_the_published_retry_and_leaves_submitting` |
| `settledTicketsLeaveNoTerminalLookupEntry` | Dopo ogni forma di rimozione non rimangono riferimenti all'esecuzione | Portato · `each_settlement_removes_the_terminal_lookup_and_cannot_release_twice` esercita le sei varianti Java e verifica contatore del lookup, prenotazioni, drop e assenza di nuove notifiche dopo una seconda rimozione |
| `finishingPreviousSubmitKeepsPublishedRetryReachableForTerminalRemoval` | Il completamento del primo submit non elimina l’indice del retry | Portato al motore · `terminal_removal_after_submit_still_finds_the_delayed_retry` pubblica un retry durante il primo submit, respinge il duplicato e lo rimuove per ID dopo il ritorno del submit. Il retry non viene consegnato al tempo di eleggibilità. |
| `futureTicketNeverEntersReadyIndexAtAdmission` | Un ticket futuro occupa una prenotazione senza diventare selezionabile | Equivalente · `delayed_tickets_stay_out_of_the_ready_index_and_promote_when_due` |
| `promotesAtMost64PerPassAndDrainsEveryTicketExactlyOnce` | Promozione limitata a 64 per passata e drenaggio senza duplicati | Equivalente · `promotes_at_most_64_delayed_tickets_per_pass` |
| `expiryWinsAtEligibilityAndRemainsBounded` | La scadenza vince al tempo di eleggibilità e resta limitata per passata | Equivalente · `expiry_at_the_eligibility_boundary_wins` e `reaps_at_most_64_deadlines_per_pass` |
| `backwardClockDuringLeaseAcquisitionReturnsTicketToDelay` | Il tempo corretto durante l'acquisizione rimanda il ticket senza consumare la lease | Equivalente con clock di prova · `backward_clock_during_acquisition_returns_the_ticket_to_the_delayed_set` |
| `promotionFailureRetainsReservationAndCanRetry` | Una promozione fallita non perde la prenotazione né il ticket | Specifico dell'errore iniettabile nell'indice Java. Gli indici Rust non permettono l'iniezione arbitraria di un errore su un ticket valido |
| `failedAdmissionReleasesReservationWithoutLifecycleCallout` | Un'ammissione fallita non conserva posti né consegna callback di rimozione | Equivalente per i rifiuti pubblici del motore · `global_and_per_function_caps_refuse_with_the_owned_entry` e `duplicate_admission_returns_the_new_entry_and_preserves_the_existing_payload`. L'eccezione arbitraria dell'indice Java non è iniettabile |
| `repeatedRemovalReleasesDelayedReservationExactlyOnce` | Rimozione ripetuta di lavoro ritardato in tutte e tre le varianti | Portato · `each_settlement_removes_the_terminal_lookup_and_cannot_release_twice` usa ticket futuri per le varianti ticket, funzione ed esecuzione e ripete ciascuna rimozione senza nuove notifiche |
| `terminalRemovalDuringClaimReleasesLeaseWithoutDispatch` | La conclusione durante il claim impedisce il submit | Equivalente per il confine di commit · `removal_during_lease_acquisition_releases_the_lease_without_submit`. La prova Rust rimuove per ticket |
| `closeRetainsFutureWorkAndRestartDispatchesWhenDue` | Chiudere il worker conserva il lavoro e il riavvio può consegnarlo | Equivalente per la proprietà · `close_retains_queue_entries_and_restart_dispatches_them` e `delayed_ticket_wakes_at_its_boundary` |
| `disposeReleasesFutureWorkAndRefusesRestartAndAdmission` | Dispose libera pending/claim e chiude le nuove ammissioni | Equivalente · `dispose_refuses_future_admission_and_removes_pending_and_claimed` e `dispose_permanently_refuses_restart` |
| `idleBudgetBoundsFarFutureAndRoundsUpEarlierEvents` | L'attesa idle resta limitata e arrotonda verso l'alto piccoli ritardi | Equivalente · `idle_budget_uses_safety_bounds_and_rounds_up_sub_millisecond_events` |
| `idleBudgetUsesQueueDeadlineBeforeEligibility` | Svegliare prima per la deadline che per l'eleggibilità quando questa è successiva | Equivalente · `idle_budget_uses_safety_bounds_and_rounds_up_sub_millisecond_events` |
| `earlierInsertionBetweenPassAndParkCannotLoseWakeSequence` | La notifica arrivata prima del park non va persa | Equivalente · `notification_during_pass_is_not_lost_before_the_park` |
| `failedPromotionStillDeliversAlreadyReapedExpiry` | Un errore di promozione non cancella le scadenze già raccolte | Specifico dell'indice Java iniettabile per quell'errore. `expired_callback_panic_neither_strands_selected_claim_nor_skips_other_expiries` verifica il caso Rust di errore in un callback dopo la raccolta |

| Caso Java · `SchedulerEngineDispatchTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `selectionWithoutCapacityKeepsTheTicketAndItsReservation` | Una mancata acquisizione lascia ticket e prenotazione disponibili | Equivalente · `conformance_no_loss_denied_then_granted_for_both_strategies` |
| `aBlockedGenerationIsSkippedByFurtherPassesUntilItIsSignalled` | Il motore evita di risondare una generazione bloccata prima della notifica | Equivalente · `a_denied_generation_is_skipped_by_further_passes_until_signalled` |
| `aBlockedGenerationIsReExaminedAfterAParkTimeoutWithNoSignal` | Il wake di fallback rivaluta la capacità senza notifica esplicita | Equivalente · `silent_capacity_change_is_re_examined_after_the_fallback_bound` |
| `aThrowingLifecycleCalloutNeitherKillsTheWorkerNorStrandsTheClaim` | Una failure del callback non uccide il worker né perde il ticket | Equivalente · `panicking_callout_is_caught_and_backoff_continues` e `panicking_acquisition_aborts_the_claim_and_yields` |
| `aWorkerKilledByAnErrorLeavesTheEngineRestartable` | Il fallimento del worker restituisce l'ownership dell'unico worker | La distinzione Java tra `Error` fatale ed eccezione recuperabile è specifica JVM. `abort_before_first_poll_clears_the_single_worker_flag` e `duplicate_start_is_refused_and_restart_after_joined_close_succeeds` verificano perdita e riacquisto di ownership |
| `aSubmitPathThatThrowsStillReleasesTheReservation` | Un submit che fallisce rilascia il posto coda | Equivalente · `submit_panic_releases_the_lease_and_finishes_the_reservation` |
| `aSubmittedDispatchReleasesTheReservationAndLeavesTheIndex` | Il submit riuscito rilascia la prenotazione di coda, non la lease fisica | Equivalente · `successful_submit_retains_its_lease_beyond_reservation_release` |
| `aSubmitThatThrowsReturnsTheLeaseAndRejectsTheTask` | Fallimento del submit rilascia e notifica il rifiuto | Equivalente · `submit_failure_releases_the_lease_before_rejection_and_finishes_the_reservation` |
| `aConcurrentEnqueueCannotTakeTheSlotReservedByAnInFlightSubmit` | Un nuovo arrivo non supera un posto trattenuto da un submit in corso | Equivalente · `reservation_survives_claim_and_submitting_for_the_global_cap` |
| `theGateStaysFreeWhileALifecycleCalloutIsInFlight` | Il callback di lifecycle può rientrare nel motore senza deadlock | Equivalente · `submit_callback_reentry_runs_outside_the_gate` |
| `aThrowingLeaseReleaseAfterAFailedSubmitStillSettlesReservation` | Un rilascio fallito non abbandona la prenotazione coda | Equivalente · `panicking_lease_release_still_notifies_rejection_after_slot_release` |
| `aTicketPastItsQueueDeadlineIsExpiredBeforeAnySelection` | Lavoro scaduto non entra nella selezione | Equivalente · `expired_ready_burst_never_escapes_the_bounded_reap_to_dispatch` |
| `anEnqueueBeyondTheReservationCapIsRefusedWithoutTouchingTheIndex` | Il tetto rifiuta senza mutare l'indice o perdere il payload rifiutato | Equivalente · `global_and_per_function_caps_refuse_with_the_owned_entry` |

| Caso Java · `SchedulerEngineQueueSnapshotTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `snapshotCountsPendingClaimedAndSubmittingSeparately` | Distinguere le tre fasi nello snapshot | Equivalente · `snapshots_and_reservations_are_exact_during_claim_and_submit` |
| `aSwitchNeverDuplicatesThePendingPopulation` | Lo switch conserva la cardinalità fino al drenaggio | Equivalente · `switching_both_directions_preserves_ready_delayed_and_equal_deadline_order` e `worker_switch_stress_is_bounded_and_leaves_no_duplicate_dispatch` |
| `reservedCountTracksAdmissionThroughSettlementWithoutScanningTheBacklog` | I contatori seguono le transizioni senza una scansione | Equivalente per l'osservabile · `snapshots_and_reservations_are_exact_during_claim_and_submit`; il lookup dei contatori è diretto nel pending store |
| `removingAPendingTicketReleasesItsReservation` | Rimuovere il pending restituisce il posto | Equivalente · `remove_of_a_pending_entry_returns_it_and_prunes_its_function` |
| `aDrainListenerWaitsForAStillActiveReservationBeforeFiring` | Il callback di drenaggio attende l'ultimo posto | Equivalente · `drain_listener_fires_once_at_zero_and_clear_draining_cancels` |
| `clearDrainingCancelsAPendingDrainForARenewedRegistration` | Cancellare il drenaggio interrompe la notifica prevista | Equivalente · `drain_listener_fires_once_at_zero_and_clear_draining_cancels` |
| `switchObserverSeesCommittedNoopAndRefusedOutcomes` | Metriche e osservatore distinguono commit, no-op e rifiuto | Equivalente · `switch_outcome_cells_are_lazy_and_count_committed_noop`, `switch_refuses_10001_reserved_and_the_old_strategy_still_dispatches` e `switch_timeout_leaves_the_old_strategy_and_queue_whole`. La strategia sconosciuta viene rifiutata prima dell'engine |
| `aThrowingSwitchObserverNeverFailsTheSwitchItself` | Un osservatore fallito non modifica il risultato dello switch | Equivalente · `observer_panic_and_reentry_do_not_change_the_reported_switch_outcome` |

## Conformità delle due policy

| Caso Java · `SchedulerConformanceTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `removingATicketMakesItUnselectable` | L'indice non seleziona un ticket rimosso | Equivalente · `select_leaves_the_head_in_place_until_removal` |
| `removingAnAbsentTicketIsANoOp` | La rimozione assente non muta l'indice | Equivalente · `absent_remove_is_idempotent` |
| `duplicateAddIsRejectedAndTheOriginalTicketSurvives` | L'inserimento duplicato conserva il primo ticket | Equivalente · `duplicate_add_is_rejected_before_mutation` |
| `selectIsAPureScanAndDoesNotMutateTheIndex` | Una seconda selezione senza mutazioni osserva lo stesso elemento | Equivalente · `select_leaves_the_head_in_place_until_removal` ed `empty_scans_do_not_reorder_the_index` |
| `aTicketNotYetDueIsNotSelectable` | Prima del tempo di eleggibilità un ticket non è selezionabile | Equivalente · `future_head_blocks_later_ready_in_same_group_at_index_level` e `delayed_tickets_stay_out_of_the_ready_index_and_promote_when_due` |
| `deferAllowsProgressWithoutLosingTheDeferredTicket` | La rinuncia temporanea non fa perdere il ticket né impedisce altri progressi | Equivalente · `oracle_matches_all_18_java_cases` confronta il defer; `acquisition_failure_yields_other_runnable_generation_then_falls_back` verifica il pass |
| `clearRemovesEveryTicketAndBookkeeping` | L'indice svuotato perde ticket e memoria dei turni | Equivalente · `clear_resets_identity_and_turn_bookkeeping` |
| `aGenerationTheRunnablePredicateRejectsIsNeverSelected` | Il filtro blocca una generazione senza rimuovere i suoi ticket | Equivalente · `blocked_generation_is_skipped_then_selectable_without_mutation` |
| `syncAndAsyncOnTheSameFunctionBothDispatchWithoutLoss` | Entrambe le modalità condividono la coda senza perdita | Portato al confine HTTP · `sync_and_async_requests_share_one_backlog_for_each_registered_policy` trattiene un lease, osserva due ticket per la stessa funzione, poi verifica una consegna associata a ciascun ID e il drenaggio. La build con `async-queue,sync-queue` esercita entrambe le policy; la build solo sync esercita `shared-queue`. |
| `admissionIsRefusedOnceTheStoreIsFullAndNothingIsLostOrDuplicated` | Il secondo arrivo con coda piena non sostituisce il primo | Equivalente · `queue_size_one_refuses_a_second_pending_async_admission` e `global_and_per_function_caps_refuse_with_the_owned_entry` |
| `aTicketIsNeverSubmittedTwiceForTheSameAttemptWhenCapacityIsDeniedThenGranted` | Dopo il rifiuto della lease, il grant successivo consegna una volta sola | Equivalente e rafforzato · `conformance_no_loss_denied_then_granted_for_both_strategies` |
| `aDeniedLeaseDoesNotReorderTheQueue` | La rinuncia non ruota il backlog sotto nessuna policy | Portato · `conformance_no_loss_denied_then_granted_for_both_strategies` verifica l'ordine esatto dei 70 ticket dopo il segnale |
| `aThrowingLeaseAcquisitionDoesNotStarveAnotherFunction` | Un errore presso una funzione non impedisce il progresso di un'altra | Equivalente · `acquisition_failure_yields_other_runnable_generation_then_falls_back` e `panicking_acquisition_aborts_the_claim_and_yields` |
| `aThrowingGenerationAloneIsRetriedOnTheNextPass` | L'unica generazione disponibile viene ritentata al prossimo pass | Equivalente · `acquisition_failure_with_nothing_else_runnable_is_retried_next_pass` |
| `aTicketPastItsQueueDeadlineExpiresExactlyOnceAndIsNeverDispatched` | La deadline impedisce dispatch e produce una sola notifica | Equivalente · `each_settlement_removes_the_terminal_lookup_and_cannot_release_twice` ed `expiry_at_the_eligibility_boundary_wins` |
| `removeAllForOnlyDropsTicketsOfThatFunctionsGeneration` | La rimozione non altera le altre funzioni o la sostituta | Equivalente · `remove_all_for_drops_only_that_function_and_clears_its_cap` e `inactive_function_cleanup_releases_old_queue_cap_and_keeps_replacement_cap` |
| `oneBlockedFunctionDoesNotStarveARunnableOne` | Un nome bloccato non impedisce il progresso del secondo | Equivalente · `deep_blocked_heads_do_not_hide_ready_work` e `acquisition_failure_yields_other_runnable_generation_then_falls_back` |
| `runnableWorkBeyondBlockedTicketsEventuallyDispatches` | I ticket oltre il 63º/64º bloccato non restano invisibili | Equivalente al confine della selezione · `deep_blocked_heads_do_not_hide_ready_work` verifica entrambe le policy |
| `functionRemovalWhileAcquiringLeaseSettlesTheClaim` | La rimozione della funzione durante l'acquisizione libera il claim senza dispatch | Equivalente · `remove_all_for_during_acquisition_settles_the_claim_and_clears_the_cap` |
| `removingAPendingTicketReleasesItsReservationSymmetricallyWithAdmission` | Rilasciare la prenotazione usata dall'ammissione | Equivalente · `remove_of_a_pending_entry_returns_it_and_prunes_its_function` e `each_settlement_removes_the_terminal_lookup_and_cannot_release_twice` |
| `switchingToTheSameStrategyIsANoOpAndKeepsEveryPendingTicket` | Lo switch alla strategia attiva preserva il backlog | Equivalente · `switch_refuses_10001_reserved_and_the_old_strategy_still_dispatches`, che verifica il no-op prima del controllo del tetto |
| `capIncludesClaimsAndSubmitsUntilTheReservationEnds` | I posti risultano occupati nelle fasi del claim e del submit | Equivalente · `reservation_survives_claim_and_submitting_for_the_global_cap` |
| `concurrentAdmissionsCannotBothTakeTheLastSlot` | Due ammissioni contemporanee per un solo posto producono un unico vincitore | Portato · `concurrent_admissions_share_the_last_slot_under_both_policies` verifica prenotazione e dispatch del vincitore |
| `removalDoesNotEraseTheOccupancyOfAnOldSubmit` | Il submit precedente mantiene la quota anche dopo la rimozione | Portato per entrambe le policy · `removed_generation_keeps_submitting_reservation_until_its_callback_returns` ritira la vecchia generazione con il registro reale. La nuova generazione esiste ma resta bloccata dal tetto per nome finché il submit precedente occupa la riserva. |
| `capUpdatesAndRemovalAreVisibleToTheAdvisoryCheck` | L'ammissione vede il cap aggiornato e la rimozione lo libera | Equivalente per l'ammissione · `global_and_per_function_caps_refuse_with_the_owned_entry` e `remove_all_for_drops_only_that_function_and_clears_its_cap`. La lettura consultiva Java ha un percorso diverso |
| `advisoryQueueFullCheckDoesNotWaitForTheEngineGate` | La lettura consultiva Java non si accoda al rebuild o alla selezione | Differenza architetturale · il motore Rust osserva le prenotazioni sotto il gate e controlla atomicamente la capienza nel punto di ammissione. Il test Java asserisce una proprietà che il percorso Rust non promette |
| `staleAdmissionNeverBecomesAnEngineReservation` | Una generazione inattiva viene rifiutata prima di lasciare una prenotazione | Equivalente · `stale_generation_and_disposed_engine_refuse_before_cap_metadata` |
| `capacityBlockedButLiveGenerationCanQueue` | Una generazione valida con tutta la capacità occupata può ancora accodarsi | Equivalente · `real_registry_lease_blocks_until_signal_and_release_returns_capacity` |
| `anOldGenerationCannotEnterAfterTheNewOneIsRegistered` | L'ammissione non accetta un ticket della vecchia generazione | Equivalente · `stale_generation_and_disposed_engine_refuse_before_cap_metadata` e `inactive_function_cleanup_releases_old_queue_cap_and_keeps_replacement_cap` |

## Segnali di capacità e confini del motore

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `CapacitySignalWakesTheEngineTest.aConcurrencyRaiseOnReRegistrationWakesTheEngine` | L'aumento della capacità riattiva il worker senza attendere il polling | Equivalente · `re_registration_raise_opens_once` verifica il segnale e `concurrency_patch_wakes_blocked_queue_without_waiting_for_poll_timer` la consegna nella composizione pubblica |
| `CapacitySignalWakesTheEngineTest.releasingADirectDispatchLeaseWakesTheEngine` | La liberazione di una lease diretta apre uno slot al worker | Equivalente per composizione · `direct_lease_release_opens_once_and_retired_release_does_not_signal` verifica il segnale diretto. `held_capacity_release_wakes_before_the_fallback_bound` verifica la ripresa del worker quando un rilascio lo segnala |
| `MaxLifetimeOverridesTheAttemptTimeoutTest.aRunInsideItsOwnTimeoutIsCutAtMaxLifetimeAndItsAnswerIsDiscarded` | Il limite assoluto prevale sul tempo residuo del tentativo | Equivalente · `queued_execution_expires_and_releases_every_owner` esercita una richiesta in corso e `elapsed_lifetime_expires_despite_a_future_public_timestamp_and_late_answer` rifiuta la pubblicazione tardiva |
| `SchedulerEngineRemoveAllForGateDisciplineTest.removeAllForNeverRacesConcurrentAdmissionEvenUnderContinuousPressure` | Mutazioni di rimozione e ammissione sono serializzate anche sotto pressione | Equivalente · `remove_all_for_scan_races_admission_without_losing_or_panicking` avvia il produttore, ripete 50 rimozioni e chiude con tutte le prenotazioni rilasciate |

| `RuntimeArchitectureTest.executionRuntimeDoesNotDependOnSpringFabric8OrQueueModules` | L'engine non impone dipendenze framework o provider | Adattato ai confini Cargo · le dichiarazioni dei crate e il grafo risolto sono verificati per core, async, sync e runtime-config con entrambe le code. Tutti e quattro risolvono gli stessi 110 pacchetti e rispettano la policy. Il controllo dei grafi non sostituisce un controllo degli import interni alla crate |

## Ammissione sincrona

| Caso Java · `SyncQueueAdmissionControllerTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `rejectsWhenDepthExceeded` | Rifiutare quando è raggiunta la profondità ammessa | Equivalente · `depth_is_checked_before_the_estimate_and_survives_admission_disabled` e `depth_refusal_uses_live_headers_and_reuses_the_refused_key` |
| `rejectsWhenEstimatedWaitTooHigh` | L'attesa stimata sopra la soglia rifiuta l'ammissione | Equivalente · `estimated_wait_refusal_uses_the_shared_estimator` |
| `acceptsWhenUnderLimits` | Con campioni sufficienti e profondità e attesa entro i limiti si ammette | Equivalente · `fractional_max_wait_is_strictly_greater_than_and_equality_is_admitted` accetta al limite con stima positiva |
| `subSecondMaxEstimatedWaitIsNotTruncated` | Conservare la precisione sotto il secondo, inclusa la soglia zero | Equivalente · `fractional_max_wait_is_strictly_greater_than_and_equality_is_admitted` distingue due soglie a 1 ns di distanza. `zero_max_wait_rejects_when_filtering_is_enabled` verifica il caso zero |

## Verifiche locali

```sh
./gradlew --offline -PjavaVersion=25 :execution-runtime:test \
  --tests 'it.unimib.datai.nanofaas.execution.*'
cargo test --locked --offline --workspace
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features runtime-config,async-queue,sync-queue --test runtime_config
```

DeepSeek `xhigh` ha riesaminato la gara tra cambio di strategia e
acquisizione. I sorgenti Rust e le prove esistenti confermano che il
cambio può concludersi mentre l'acquisizione è in corso e che il ticket
rientra una sola volta nel nuovo indice. La regressione con clock
controllato riguarda la combinazione con la correzione dell'istante di
eleggibilità.

## Coordinatore dei tentativi

| Caso Java · `AttemptCoordinatorTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `archivedRemoteAdmissionFailureRetainsStatusAndRetryHint` | Conservare status 429 e Retry-After del rifiuto remoto in archivio | Portato al confine di processo · `remote_native_refusal_keeps_live_and_replay_views_distinct` inoltra a un peer su loopback che rifiuta l’ammissione. Il GET canonico conserva 429 e `retry-after: 1` per l’ID restituito dal replay, con un solo POST remoto. Java osserva lo stesso esito nel record e conclude il waiter eccezionalmente. |
| `terminalRuntimeRejectionRetainsHttpMetadataInCompletionAndArchive` | Conservare status e Retry-After sia al chiamante sia nello status dell'esecuzione | Portato · `callback_selected_status_headers_and_encoding_follow_java_source` verifica entrambi dopo il rifiuto 429 e negli altri errori terminali |
| `callbackFirstColdStartCompletionAttributesOnlyActualLocalTransport` | Attribuire solo il nodo che ha effettivamente eseguito il lavoro | Equivalente per composizione · `terminal_cloud_errors_require_correlated_execution_evidence_on_replay` confronta esiti con e senza ricevuta di esecuzione correlata. `docker_one_shot_queued_invocation_waits_for_receipt_after_early_response` copre l’ordine fra risposta e ricevuta durante il dispatch. La prova Java esercita direttamente il completamento a freddo del coordinatore. |
| `executedHandlerErrorRetainsNodeButAdmissionFailureAndStaleProofDoNot` | Un errore eseguito conserva il nodo. Un rifiuto e una callback obsoleta non possono attribuirlo | Portato per composizione · `offload_managed_errors_preserve_physical_attribution_on_buyer_replay` distingue errore eseguito, rifiuto e incarnazione ritirata. `stale_positive_attempt_does_not_mutate_the_execution` verifica il fence di tentativo per una callback obsoleta. |
| `offloadedHandlerErrorKeepsTerminalExecutionIdInOutcomeAndCompletion` | L’ID remoto sopravvive come header preservando l’ID dell’origine | Portato · `offload_managed_errors_preserve_physical_attribution_on_buyer_replay` conserva l’ID dell’origine e l’header con l’ID del seller nell’errore inviato al chiamante, nel replay e nel GET dello storico, con un solo POST remoto. |
| `retryHintIsCalculatedOnceAndStaleCompletionCannotReplaceIt` | Il vincitore fissa una volta sola l'istante del retry e ignora l'altra risposta | Portato · `competing_attempt_completions_choose_one_retry_and_keep_its_hint` usa due Retry-After distinti e verifica che solo il vincitore prepari il prossimo tentativo |
| `logicalOutcomeDoesNotReleasePhysicalOwnership` | Callback e risultato logico non restituiscono la capacità fisica | Equivalente · `callback_completes_held_caller_and_keeps_capacity_until_drain` |
| `logicalOutcomeDoesNotReleasePhysicalOwnershipAcrossAStrategySwitch` | Cambiare strategia tra conclusione e drenaggio non restituisce la lease | Portato · `scheduler_switch_preserves_pending_invocation_and_dispatches_it_once` conclude la prima invocazione via callback mentre il trasporto è bloccato, cambia strategia e verifica la prenotazione fisica e lo status dopo il drenaggio |
| `retryBudgetCountsAdditionalAttempts` | Max retries conta tentativi aggiuntivi, inclusi zero e tre | Equivalente per composizione · `default_max_retries_produces_four_attempts_with_preserved_identity` verifica tre retry. `callback_selected_status_headers_and_encoding_follow_java_source` esercita errori terminali nel fixture maxRetries zero |
| `duplicateLateRefusalConcludesOnceWithNoAttemptMeasurements` | Il rifiuto ripetuto restituisce il primo errore una volta e non conta un tentativo fisico | Equivalente · `retry_refusal_preserves_error_status_headers_and_leaves_the_original_unchanged` e `saturated_direct_retry_counts_retry_and_queue_rejection` |
| `simultaneousCallbackAndHttpCompletionSelectOneDueTime` | Risposte simultanee preparano un unico retry | Portato · `competing_attempt_completions_choose_one_retry_and_keep_its_hint` usa la transizione condivisa da callback e trasporto e verifica esattamente una prenotazione |
| `waitingRetryCannotReleaseAnUndrainedPhysicalLease` | Il retry in attesa non può liberare il trasporto precedente | Equivalente · `failed_callback_retry_refusal_keeps_original_error_and_physical_lease` ed `late_http_after_callback_failure_does_not_terminate_the_retry` |
| `anAttemptDeadlineIsNotArmedOnTheCommonPool` | Evitare l'accumulo di timer cancellati sul pool globale della JVM | Specifico di ForkJoinPool e CompletableFuture. I tentativi Rust possiedono il timeout del trasporto e sono osservati dallo shutdown, verificato da `shutdown_cancels_held_transport_and_pending_retry` |

### Attribuzione del nodo

Rust espone `X-NanoFaaS-Execution-Node` quando osserva una ricevuta
correlata oppure quando il trasporto HTTP dichiara una sola volta
il nodo atteso dal piano offload. Il replay conserva l’attribuzione e
usa lo stesso ID di esecuzione. La prova integrata osserva un solo POST
al seller. [Prova offload](offload-dispatch.md#errori-da-una-replica-gestita) ·
[Riproduzione dello scostamento iniziale](https://github.com/Nanofaas/nanofaas-control-plane-rust/issues/3)

## Deadline facoltative e verifica con modello

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `SchedulerEngineDeadlineGuardRegressionTest.finishSubmitOnANullDeadlineTicketDoesNotThrowWhileDeadlinesIsNonEmpty` | Concludere un ticket senza deadline mentre un altro possiede una deadline reale | Portato · `settling_a_ticket_without_a_deadline_preserves_the_next_deadline` verifica submit e rimozione senza deadline, poi la scadenza del ticket distinto |
| `SchedulerEngineDeadlineGuardRegressionTest.orphanDropOnANullDeadlineTicketDoesNotThrowWhileDeadlinesIsNonEmpty` | Rimuovere un elemento orfano dall'indice lasciando intatta la deadline altrui | Specifico del fixture Java che scrive direttamente in un indice iniettabile. Rust ammette via l'engine che possiede store e indice sotto un unico gate. La nuova prova verifica il percorso pubblico di rimozione senza deadline |
| `SchedulerModelTest.tenThousandRandomOperationsPreserveWorkConservationIdempotenceAndInvariants` | Diecimila operazioni conservano il lavoro, le lease e le identità dei tentativi | Portato con due modelli deterministici · `seeded_scheduler_operations_preserve_work_and_release_each_ticket_once` verifica il motore dopo ogni operazione. `seeded_scheduler_model_keeps_retries_and_terminal_outcomes_consistent` usa il vero motore e la conclusione Rust per altre 10.000 operazioni, incluse ammissioni, retry, esiti terminali, scadenze, callback obsoleti, capacità e cambi di policy. Controlla identità e risorse dopo ogni passo. I grant rappresentano il trasporto simulato del riferimento Java. |

## Stimatore di attesa

| Caso Java · `WaitEstimatorRetentionTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `maintenanceDropsEveryIdleFunctionAndKeepsActiveOnes` | La manutenzione rimuove gli stati scaduti e conserva campioni recenti | Equivalente per i confini · `recorded_wait_estimator_oracle_22_rows` riproduce le righe di rimozione e manutenzione e `dispatch_racing_idle_reclamation_counts_the_new_sample_once` verifica la sopravvivenza del campione recente |
| `admissionChecksNeverDropStatesAndMaintenanceDoes` | Un lookup ordinario non svuota gli stati altrui; la manutenzione sì | Equivalente per composizione · `recorded_wait_estimator_oracle_22_rows` confronta il tempo scaduto, poi la manutenzione. Rust può liberare uno stato idle durante una stima per nome ignoto quando la tabella è piena, come nel caso Java dedicato |
| `anIdleFunctionEstimatesInfinityAndMaintenanceDropsItsState` | Uno stato senza campioni non genera una stima finita | Equivalente · `recorded_wait_estimator_oracle_22_rows` confronta finestra scaduta e manutenzione |
| `defaultStateCapacityRejectsOnlyThe8193rdLiveFunction` | La tabella di default limita gli stati e rifiuta il successivo nome vivo | Portato al limite effettivo · `default_state_capacity_rejects_the_8193rd_live_function` registra 8.192 nomi distinti, verifica 8.192 campioni e stime finite per due nomi registrati. Il nome successivo riceve infinito e lascia intatto lo stato. |
| `fullLiveFunctionCapacityRejectsUnknownFunctionConservatively` | Un nome ignoto con tabella piena riceve infinito; il suo dispatch conta solo globalmente | Equivalente · `full_live_table_refuses_unknown_even_with_global` e `concurrent_dispatch_and_maintenance_preserve_counts_and_state_cap` |
| `overflowEvictsAnIdleStateBeforeUsingLiveGlobalHistory` | Una tabella piena può liberare uno stato idle e tornare alla storia globale | Portato alla stima · `estimating_an_unknown_function_evicts_only_the_idle_state_at_capacity` parte da tre stati, stima 5 s per un nome ignoto e verifica che entrambi gli stati recenti restino disponibili con stima individuale di 10 s. Nessun dispatch interviene tra le due osservazioni. |
| `expiryAndRemovalFreeStateSlots` | Scadenza e rimozione esplicita restituiscono lo spazio per il prossimo nome | Equivalente · `idle_eviction_allows_new_state_after_maintenance` e `removal_keeps_global_history` |
| `anOlderClockReadingCannotReorderOrExpireNewerSamples` | Un timestamp precedente non fa regredire la finestra | Equivalente per la stima · `monotonic_rollback_cannot_revive_expired_samples`. Il caso di registrazione con timestamp precedente e campione recente ancora presente è coperto dall'uso comune del watermark ma non asserito separatamente |
| `instantRangeBoundariesDoNotOverflowCutoffCalculation` | La proiezione degli estremi temporali non causa wraparound | Equivalente · `actual_java_epoch_and_clamp_oracle_ten_rows` e `recorded_window_edges_oracle_12_rows` |
| `removalDropsFunctionStateImmediately` | Rimuovere il nome svuota subito il suo stato senza cancellare la storia globale | Equivalente · `removal_keeps_global_history` |

| Caso Java · `WaitEstimatorTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `returnsZeroWhenQueueDepthIsZeroEvenWithoutSamples` | Una coda vuota ha stima zero | Equivalente · riga `empty-zero-depth` del test `recorded_wait_estimator_oracle_22_rows` |
| `returnsInfinityWithoutAnyThroughput` | Con coda occupata e nessun completamento, l'attesa è infinita | Equivalente · riga `empty-positive-depth` dello stesso oracolo |
| `usesPerFunctionWhenEnoughSamples` | Superata la soglia usare la frequenza della funzione | Equivalente · riga `threshold-function` |
| `fallsBackToGlobalWhenSamplesInsufficient` | Sotto la soglia usare la frequenza globale | Equivalente · riga `below-threshold-global` |
| `removeFunctionState_clearsPerFunctionEvents` | La rimozione riporta il nome al fallback globale | Equivalente · `removal_keeps_global_history` |
| `theEstimateNeverExceedsTheExactWindowEstimate` | La stima a bucket non supera il riferimento che conta gli eventi uno a uno | Portato · `bucketed_wait_never_exceeds_an_exact_window_on_seeded_dispatches` |
| `theStraddlingBucketCountsTowardTheEstimateButNotTowardThePerFunctionThreshold` | Il bucket parziale può aumentare il throughput stimato senza far raggiungere la soglia locale | Equivalente · `bucket_boundary_and_straddling_use_source_window_math` |
| `subSecondWindowsUseProportionalBuckets` | Una finestra inferiore al secondo mantiene confini proporzionali | Equivalente · righe `subsecond-*` di `recorded_wait_estimator_oracle_22_rows` e oracolo `recorded_window_edges_oracle_12_rows` |
| `aHotFunctionsEstimateCountsEveryDispatch` | Centomila dispatch nella stessa finestra contano tutti | Portato · `one_hot_function_keeps_every_sample_in_a_bucket` |
| `recordingADispatchAllocatesNothing` | Il percorso a caldo non alloca per ogni dispatch | Portato con misura isolata · `recording_a_warmed_function_stays_within_the_java_allocation_budget` verifica il contatore con un’allocazione nota, riscalda il nome, poi misura le richieste all’allocatore sul thread di un milione di campioni. Osservati 0 byte, con limite Java inferiore a 64 KiB. La prova misura il percorso dello stimatore e usa un proprio eseguibile. |
| `concurrentRecordingAndEstimatingLoseNoDispatch` | Lettori e scrittori concorrenti conservano la contabilità | Portato · `concurrent_dispatch_and_maintenance_preserve_counts_and_state_cap` aggiunge una stima concorrente e verifica conteggio globale e per funzione al limite della tabella |
| `aDispatchRacingTheRetirementOfItsIdleStateIsCountedExactlyOnce` | La manutenzione concorrente non perde né duplica il nuovo campione | Portato · `dispatch_racing_idle_reclamation_counts_the_new_sample_once` confronta i contatori a ogni confine delle 128 gare |

## Evidenza locale Rust

Confronto del 13 dicembre 2026 su `aarch64-apple-darwin` con Rust 1.100.1.
La base `124cbcaf` è stata verificata con le correzioni alle fixture di
`3c5d827`. I test del pool usano un orologio simulato con avanzamento
esplicito mentre i socket loopback eseguono operazioni reali.

| Ambito | Prova Rust | Risultato |
| --- | --- | --- |
| P1, prenotazioni | `pending_work` e `pending_work_root_review` | 20 + 1 casi, inclusi `claim_still_consumes_its_queue_reservation` e `legal_store_transitions_match_the_executed_java_oracle` |
| P2, cambio di strategia | `scheduler_switch_tests` | 24 casi, inclusi cambio bidirezionale, claim durante lo switch, soglia 10.000/10.001, timeout e scadenza concorrente |
| P3, worker | `scheduler_worker_tests` | 17 casi, inclusi `enqueue_wakes_an_empty_worker_loop` e `held_capacity_release_wakes_before_the_fallback_bound` |
| P3, retry ed esito | `queued_attempt_model::seeded_scheduler_model_keeps_retries_and_terminal_outcomes_consistent` | 1 caso deterministico |

Con `async-queue,sync-queue` il target `--lib` del control plane ha passato
513 test sia in serie sia in parallelo. La prova TLS è esclusa dalla suite
standard. Lo script `scripts/check_http_pool_tls_local.py` ha superato i
cinque casi sul binario di test con entrambe le code in Linux ARM64
(`rust:1.100.1-bookworm`). Su macOS la verifica nativa ha restituito
`UnknownIssuer` anche nel caso trusted con la CA temporanea del processo.
Non sono state modificate le autorità attendibili di sistema.

Su `b67ac283` la suite `cargo test --locked --workspace --no-fail-fast`
ha superato 934 prove. Delle tre escluse, due riguardano il processo reale
della CLI e sono passate dopo la build del control plane. La terza è la
prova TLS descritta sopra. Anche `xtask build --verify --profile dev`
ha prodotto i quattro artefatti (core, async, sync, entrambe). Ogni manifest
riporta i soli moduli richiesti, la stessa revisione e lo SHA-256 verificato
del binario.

Le suite API, server e CLI di
ciascuna coda hanno eseguito un test per target. Vedi i
[comandi di riproduzione](../../architecture/selected-modules.md#scheduler-e-target-di-test).

Dopo l’estrazione Java in `438079349f8e0bde9fa51b879c7af21088ebb252`,
`:scheduler:test` ha eseguito 161 casi e `:execution-runtime:test` 219.
Il confronto per classe e metodo conserva i 379 casi precedenti e aggiunge
`SchedulerArchitectureTest`. La corrispondenza riguarda gli effetti
descritti nella matrice. I tempi delle due implementazioni non sono stati confrontati.
