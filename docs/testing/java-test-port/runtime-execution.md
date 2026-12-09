# Conservazione ed esiti della libreria execution-runtime

Questa scheda confronta gli 86 metodi Java di
`platform/libs/execution-runtime/.../controlplane/execution`.
Le prove di composizione del control plane sono nella
[scheda capacità e retention](capacity-retention.md).

## Transizioni e snapshot

| Caso Java · `ExecutionRecordStateTransitionTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `validTransition_queued_to_running` | Il dispatch fa avanzare lo stato da queued a running | Equivalente · `status_snapshot_follows_live_then_terminal_state` |
| `validTransition_running_to_success` | Il successo conclude il lavoro e consegna l'output | Equivalente · `callback_selected_status_headers_and_encoding_follow_java_source` esercita una richiesta già consegnata al trasporto |
| `validTransition_running_to_error` | L'errore conclude l'esecuzione con il codice originario | Equivalente · la stessa prova verifica risposte di errore mentre il trasporto è in corso |
| `markError_retainsTerminalHeadersAfterCallerMutatesMap` | Il chiamante non può alterare gli header di un esito pubblicato | Specifico della mappa mutabile Java per la mutazione successiva. Rust trasferisce la mappa dentro la risposta posseduta. `retry_refusal_preserves_error_status_headers_and_leaves_the_original_unchanged` verifica la conservazione dei valori durante il retry e la conclusione |
| `validTransition_running_to_timeout` | La scadenza conclude l'esecuzione senza accettare un esito tardivo | Equivalente · `elapsed_lifetime_expires_despite_a_future_public_timestamp_and_late_answer` |
| `validTransition_running_to_queued_viaResetForRetry` | Il retry riporta in coda e azzera il tempo di avvio del singolo tentativo | Portato · `direct_retry_preparation_counts_enqueue_and_retry_once` verifica il passaggio da tentativo avviato a queued con `attempt_started_at` azzerato. Rust conserva separatamente il tempo assoluto dell'esecuzione |
| `validTransition_queued_to_success` | Un successo selezionato prima del dispatch impedisce il dispatch inutile | Equivalente · `callback_before_dispatch_releases_each_reservation_once` |
| `invalidTransition_success_to_running_isIgnored` | Il successo terminale non torna in esecuzione | Portato al confine del retry · `a_late_terminal_publication_cannot_replace_the_first_outcome` verifica che l'inizio di un tentativo dopo il termine venga soppresso e `callback_selected_status_headers_and_encoding_follow_java_source` verifica il successo con replay intatto |
| `invalidTransition_error_to_success_isIgnored` | Il primo errore terminale non viene sovrascritto da un successo | Equivalente e rafforzato · `a_late_terminal_publication_cannot_replace_the_first_outcome` conserva errore e peso, e rifiuta avvio e retry |
| `invalidTransition_timeout_to_success_isIgnored` | Il successo tardivo non può sostituire il timeout | Equivalente · `elapsed_lifetime_expires_despite_a_future_public_timestamp_and_late_answer` |
| `snapshot_returnsConsistentView` | Lo snapshot distingue lo stato vivo dal risultato finale | Equivalente · `status_snapshot_follows_live_then_terminal_state` verifica stato e presenza di `finishedAt`. Lo snapshot pubblico Rust usa `startedAt` per l'identità temporale dell'intera esecuzione |
| `markColdStart_setsFieldsInSnapshot` | Conservare il flag e la durata di cold start dell'esito selezionato | Equivalente per l'esito · `archived_init_duration_follows_java_completion_and_outcome_sentinel` |
| `markDispatchedAt_setsFieldInSnapshot` | Il timestamp di dispatch appartiene al tentativo fisico | Specifico del DTO interno Java. Rust registra `attempt_started_at` e non espone `dispatchedAt` nello status pubblico |
| `resetForRetry_clearsColdStartFields` | Un retry non eredita il cold start del precedente tentativo | Equivalente per la risposta · `retry_retirement_preserves_error_status_headers_and_clears_cold_metadata` verifica la conclusione dopo il ritiro. Il campo di inizio del nuovo tentativo è separato dai metadati terminali |
| `markSuccess_withStatusCodeAndHeaders_reflectedInSnapshot` | Il successo conserva status selezionato, encoding e header dove l'esito è leggibile | Equivalente · `callback_selected_status_headers_and_encoding_follow_java_source` verifica sia la risposta sia lo status keyed archiviato |
| `markSuccess_withoutStatusCode_snapshotHasNullEnvelopeFields` | Una risposta senza status e header selezionati non ne inventa | Equivalente per lo status locale compatto · `local_keyless_status_is_compact_and_drains` controlla il null per lo status. La serializzazione del caso keyed con status zero è esercitata separatamente |
| `resetForRetry_afterMarkSuccess_isIgnored_envelopeUnchanged` | Callback e tentativi tardivi non possono perdere l'envelope di un successo terminale | Portato · `callback_selected_status_headers_and_encoding_follow_java_source` verifica status 404, output, header ed encoding immutati nello status e al replay dopo la callback tardiva e il drenaggio |

| Caso Java · `OutcomeHeadersTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `archivedReplayHeadersAreIsolatedFromMutableHandlerMaps` | Gli header archiviati rimangono isolati dalle mutazioni di chi li ha forniti | Specifico della mappa mutabile Java. In Rust la mappa passa per valore alla risposta e l'archivio condivide una risposta immutabile. `terminal_status_snapshot_shares_the_retained_answer_allocation` e il nuovo replay keyed verificano le viste risultanti |

## Scadenza amministrativa

| Caso Java · `ExecutionStoreAdministrativeExpiryTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aRecordThatOutlivesMaxLifetimeNotifiesTheRegisteredListenerExactlyOnce` | La scadenza attiva lo stesso effetto terminale una sola volta | Equivalente e rafforzato · `administrative_expiration_uses_the_bounded_retention_path` ripete la sweep e verifica un solo errore e una sola osservazione terminale. `background_retention_expires_unstarted_execution_without_requests` verifica la notifica al waiter |
| `aNormalSettleNeverNotifiesTheExpiryListener` | Il completamento normale non diventa una scadenza amministrativa | Portato per l'esito · `a_late_terminal_publication_cannot_replace_the_first_outcome` esegue la sweep dopo il lifetime di un record già terminato e verifica che conservi il primo esito, senza generare una seconda voce. Rust non espone il listener Java |
| `anExplicitRemoveNeverNotifiesTheExpiryListener` | La rimozione esplicita non costituisce scadenza | Specifico dello store Java · Rust non espone un'operazione equivalente di pura rimozione del record. La rimozione amministrativa della funzione può concludere il lavoro in coda con `FUNCTION_REMOVED`, verificato da `deleting_a_function_settles_its_pending_async_ticket_as_function_removed` |
| `expiryFiresOnItsOwnWithoutAnyFurtherCacheActivity` | La scadenza non richiede traffico né letture del record | Equivalente · `background_retention_expires_unstarted_execution_without_requests` |

## Conservazione e rimozione degli esiti

| Caso Java · `ExecutionStoreEvictionTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aLiveRecordIsFoundAmongTheLiving` | Lo stato vivo è leggibile prima del termine | Equivalente · `status_snapshot_follows_live_then_terminal_state` |
| `settleMovesTheRecordOutOfTheLiving` | La conclusione rimuove il record vivo e pubblica l'esito | Equivalente · `status_snapshot_follows_live_then_terminal_state`. Un record già concluso può restare fisicamente presente fino al drenaggio del trasporto |
| `settleIgnoresARecordThatIsStillRunning` | Una lettura durante il dispatch non seleziona un esito | Coperta per lo stato osservabile da `status_snapshot_follows_live_then_terminal_state`. Rust non ha il metodo separato `settle` che Java può invocare senza stato terminale |
| `settleIsIdempotent` | Una seconda conclusione non rinnova né sostituisce la prima | Equivalente · `a_late_terminal_publication_cannot_replace_the_first_outcome` |
| `aStuckRecordExpiresAfterMaxLifetime` | Un record vivo bloccato non sopravvive al limite assoluto | Equivalente · `background_retention_expires_unstarted_execution_without_requests` |
| `aFreshNonTerminalRecordSurvives` | Una manutenzione prima del limite conserva il record vivo | Equivalente · `fixed_live_lifetime_outlasts_variable_cache_horizon` verifica entrambi i lati del limite |
| `theOutcomeCapBoundsMemoryWhereTheClockCannot` | Il budget degli esiti forza la rimozione prima della scadenza | Equivalente · `outcome_byte_cap_evicts_the_oldest_outcome` |
| `removeDeletesFromBothStructures` | L'esito rimosso non può ricomparire come record vivo | Equivalente per la visibilità dopo espulsione · `status_snapshot_does_not_revive_a_completed_record_without_outcome` e `evicted_callback_result_is_gone_even_while_original_transport_is_still_held` |
| `everyTerminalStateSettles` | Successo, errore e timeout pubblicano un esito terminale | Equivalente · `callback_selected_status_headers_and_encoding_follow_java_source` e `administrative_expiry_releases_logical_execution_before_physical_ownership` |
| `everyTerminalListenerRunsEvenWhenAnEarlierOneThrows` | Un listener accessorio non deve compromettere la conclusione e il tombstone | Specifico della catena di listener Java. Rust pubblica esito e chiave sotto lo stesso lock, prima delle osservazioni. `byte_evicted_result_keeps_key_tombstone_and_replay_returns_gone` verifica la persistenza del tombstone senza esito |
| `aNotCacheableOutcomeIsDroppedButTheTerminalTransitionStillRuns` | Un esito non archiviabile viene consegnato al chiamante senza perdere il tombstone | Portato per payload raw oltre budget · `readable_raw_outcomes_are_bounded_by_bytes_for_deep_and_wide_json` |

| Caso Java · `RetentionFollowsTheReaderTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aDeliveredSynchronousAnswerIsNotKept` | Un esito sincrono senza chiave scade con il TTL compatto | Equivalente · `outcomes_expire_and_repeated_cycles_return_owner_maps_to_zero` |
| `anAsynchronousCallerHasNothingButTheId` | Un risultato async resta leggibile oltre il TTL compatto | Equivalente · `async_enqueue_accepts_202_and_full_unkeyed_archive_survives_sync_ttl` |
| `aKeyedExecutionOutlivesTheAnswerItHandedBack` | Un risultato keyed resta disponibile per replay dopo il TTL compatto | Equivalente · `keyed_retry_replay_does_not_dispatch_a_third_attempt` effettua il replay oltre quel TTL |
| `aRetryDoesNotDemoteAKeyedExecution` | Il retry non perde il legame con la chiave e il replay non esegue un nuovo tentativo | Portato · `keyed_retry_replay_does_not_dispatch_a_third_attempt` attende oltre il TTL compatto e verifica replay con lo stesso ID dopo due tentativi |
| `aPlainSynchronousOutcomeDropsThePayloadItAlreadyDelivered` | Conservare uno snapshot compatto dopo la consegna sincrona senza chiave | Equivalente · `local_keyless_status_is_compact_and_drains` |
| `anAsynchronousOutcomeKeepsThePayloadNobodyElseHas` | Conservare l'intero payload per il lettore async | Equivalente · `async_enqueue_accepts_202_and_full_unkeyed_archive_survives_sync_ttl` |
| `aKeyedOutcomeKeepsThePayloadItsReplayMustReturn` | Il replay keyed consegna il payload originale | Equivalente · `local_keyed_replay_keeps_one_outcome_and_original_output` |
| `everyOutcomeKeepsItsErrorAndItsTimings` | Lo snapshot conserva errore e dati temporali anche con esito compatto | Equivalente · `terminal_status_snapshot_shares_the_retained_answer_allocation` esercita la serializzazione di errori e tempi, e `queue_expiry_is_live_429_archived_200_and_get_retains_the_error` il percorso compatto di errore |

## Peso e budget degli esiti

| Caso Java · `OutcomeWeigherTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `jsonKeptAsTextIsCacheableWhateverItsShapeAndWeighsItsBytes` | Un payload tenuto come JSON raw viene pesato per tutti i byte | Portato al confine del budget · `readable_raw_outcomes_are_bounded_by_bytes_for_deep_and_wide_json` trattiene un JSON profondo piccolo e rifiuta l'archiviazione di quello grande |
| `deepPayloadsBeyondTheTraversalLimitAreNotCacheable` | Un albero troppo profondo non deve risultare sottostimato | Specifico dell'albero JVM. Rust valuta il costo del testo raw per lunghezza, esercitato dalla nuova prova |
| `aListOf256NullsFollowedByALargeStringIsNotCacheable` | Un ramo costoso posto dopo molti elementi deve essere contabilizzato | Portato per il caso raw · la nuova prova include 256 null e un testo più grande del budget, restituisce 200 al primo invio e 410 al replay |
| `aMapWiderThanTheLimitIsNotCacheable` | Un oggetto materializzato troppo largo non deve avere un costo sottostimato | Specifico del limite di traversal JVM. Con JSON raw il costo include tutta la rappresentazione indipendentemente dal numero delle proprietà |
| `aNonLatin1StringWeighsTwoBytesPerChar` | La contabilità usa i byte effettivi della stringa | Specifico di Compact Strings JVM per il rapporto per carattere. Rust usa la capacità del buffer UTF-8 più il costo del record |
| `aCyclicStructureIsNotCacheable` | Non trattenere grafi ciclici di oggetti arbitrari | Specifico degli oggetti prodotti in-process in Java. Il JSON raw Rust non rappresenta cicli |
| `aSharedReferenceIsNotCacheable` | Evitare contabilità ambigua per i riferimenti condivisi di un albero Java | Specifico Java · Rust condivide un solo buffer posseduto tramite `Arc`, con dimensione nota |
| `aMutableOutputIsFrozenSoLaterMutationDoesNotReachTheRetainedCopy` | Un payload archiviato è immutabile | Specifico della collezione mutabile Java per il freeze. `concurrent_initial_waiters_and_archived_replay_share_one_allocation` e `local_keyed_replay_keeps_one_outcome_and_original_output` verificano valore e condivisione Rust |
| `anOpaqueObjectIsNotCacheable` | Escludere valori senza un costo conservativo | Specifico Java per i tipi arbitrari. Gli output di produzione Rust passano da JSON raw e stringhe possedute |
| `aByteArrayOutputIsCacheableAndFrozen` | Un risultato binario ha rappresentazione immutabile e costo esplicito | Specifico Java per il clone di un array mutabile. `callback_selected_status_headers_and_encoding_follow_java_source` verifica il replay del valore base64 e dell'encoding, come stringhe immutabili |
| `saturatingAdditionClampsAtLongMaxValue` | Il peso non fa wrap in caso di overflow | Rust usa la primitiva `saturating_add` di `usize` sulle somme di peso. Il test Java esercita una funzione propria e il limite di `long` |
| `saturatingMultiplicationClampsAtLongMaxValue` | I prodotti del costo Java non fanno wrap | Il weigher Rust non ricostruisce il costo moltiplicando la dimensione dei nodi e degli oggetti del payload. Il budget derivato è verificato da `canonical_count_normalization_and_explicit_byte_budget_follow_java` |
| `weightAsIntClampsWeightBeyondTheIntRange` | Limitare il risultato del weigher alle dimensioni accettate da Caffeine | Specifico della conversione Java verso il weigher Caffeine. Rust contabilizza il budget in `usize` |

| Caso Java · `OutcomeWeightBudgetTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `compactOutcomesStillFitTheirCountBudget` | Un budget esplicito che copre costo strutturale e contenuto conserva tutti gli esiti piccoli attesi | Equivalente per la soglia · `outcome_weight_prices_the_rust_record_and_duplicate_id` verifica il costo e `outcome_byte_cap_evicts_the_oldest_outcome` conserva tutti gli esiti che rientrano esattamente nel budget misurato |
| `largePayloadsAreEvictedByWeightLongBeforeTheCountLimit` | Un esito grande deve consumare il budget anche quando il numero di esiti è piccolo | Equivalente per soglia · `readable_raw_outcomes_are_bounded_by_bytes_for_deep_and_wide_json` rifiuta un payload oltre il budget già al secondo esito. `outcome_byte_cap_evicts_the_oldest_outcome` verifica separatamente l'espulsione cumulativa |
| `theRetainedCountFollowsTheByteBudgetNotACount` | A parità di peso un budget maggiore conserva più esiti | Portato · `outcome_byte_cap_evicts_the_oldest_outcome` usa lo stesso carico con due budget e verifica il raddoppio degli esiti conservati, con espulsione dei più vecchi |
| `aPayloadBeyondTheTraversalBoundIsDeclinedNotPricedAtZero` | Un costo non contabilizzabile non entra gratis | Equivalente per la garanzia di budget · la nuova prova su JSON raw include tutti i byte. Il limite di traversal sugli oggetti Java è specifico della JVM |
| `aPayloadWithinTheTraversalBoundIsRetained` | Un esito che può essere contabilizzato e rientra nel budget resta leggibile | Portato per il JSON raw profondo di piccole dimensioni in `readable_raw_outcomes_are_bounded_by_bytes_for_deep_and_wide_json` |

| Caso Java · regressioni di contabilità | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `R1OutcomeByteBudgetRegressionTest.deeplyNestedAndWidePayloadsDoNotSilentlyFitTheOutcomeByteBudget` | Il contenuto oltre i limiti di traversal non può entrare sottocosto | Portato · `readable_raw_outcomes_are_bounded_by_bytes_for_deep_and_wide_json` verifica consegna iniziale, esito archiviato assente, replay 410 con lo stesso ID e budget invariato |
| `ReviewAccountingRegressionTest.aMegabyteBigIntegerMustBeWeighedOrDeclined` | Un numero enorme non può pesare come uno piccolo | Specifico Java per `BigInteger`. `local_invoke_preserves_raw_arbitrary_precision_input_and_ignores_endpoint` verifica la rappresentazione Rust come raw, che viene pesata sul numero di byte |
| `ReviewAccountingRegressionTest.nullListMustIncludeTheBackingArrayReferences` | Il costo della lista Java include anche la struttura con valori nulli | Specifico Java per la rappresentazione dell'array. Nel buffer raw Rust ogni token null occupa byte, incluso nella prova con 256 elementi |
| `ReviewAccountingRegressionTest.mutableNumberMustNotChangeTheArchivedResult` | Le mutazioni di un oggetto numerico non alterano il valore archiviato | Specifico dell'oggetto mutabile Java. `local_invoke_preserves_raw_arbitrary_precision_input_and_ignores_endpoint` e `distinct_execution_ids_never_mix_raw_bytes` verificano l'isolamento delle rappresentazioni Rust |
| `ReviewAccountingRegressionTest.aTreeWithinPerContainerLimitsStillHasATotalTraversalBudget` | Un grande albero non deve eludere il costo aggregato | Specifico dei limiti di traversal degli oggetti Java. Il buffer raw Rust ha un costo sul totale dei byte e l'ammissione in ingresso applica separatamente i limiti di forma |
| `ReviewAccountingRegressionTest.delayedExpiryAfterClearMustNotReleaseANewBindingsQuota` | La rimozione tardiva non può liberare la quota di una nuova prenotazione | Equivalente per l'ownership · `review_clear_does_not_reuse_pending_tokens_or_let_old_guard_release_new_claim`. Rust non accoda il listener di scadenza usato dal test Java |
| `R7KeyBudgetAtomicityRegressionTest.concurrentDistinctClaimsNeverExceedTheConfiguredKeyBudget` | Le chiavi distinte concorrenti non superano il tetto | Equivalente · `caller_mutex_keeps_distinct_keys_at_the_exact_cap` e `concurrent_distinct_keys_stop_at_the_exact_cap` |

## Chiavi e tombstone

| Caso Java · `IdempotencyKeyBudgetTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `concurrentClaimsOfTheSameKeyProduceASingleOwner` | Una sola richiesta ottiene la chiave e occupa un unico posto | Equivalente · `caller_mutex_allows_exactly_one_owner_for_a_shared_key` |
| `concurrentAbandonAndExpiryReleaseEachSlotExactlyOnceAndPermitNewClaims` | Rilasci espliciti e manutenzione concorrenti non lasciano perdite né liberano due volte la quota | Portato · `concurrent_abandon_and_expiry_return_each_key_slot_once` fa competere abbandono e manutenzione sul lock dello store. Il test somma i rilasci, verifica che una seconda sweep non liberi altro e riempie di nuovo il budget esatto |
| `replayOfAPresentKeyWorksAtSaturation` | Una chiave esistente può essere riletta anche quando il budget è pieno | Equivalente · `saturation_rejects_new_keys_but_serves_replays` ed `exact_key_capacity_serves_replays_at_saturation` |
| `replacingAndReclaimingTheSameAssociationNeverConsumesASecondSlot` | La ripubblicazione dopo abbandono non richiede un altro posto | Equivalente · `abandoned_binding_is_reclaimed_in_place_without_a_second_slot` e `review_abandon_reclaim_and_publication_each_restart_only_their_own_window` |
| `abandoningAClaimReleasesItsSlotOnceAndTheSlotIsReusable` | Una prenotazione rifiutata libera la chiave | Equivalente · `stale_tokens_cannot_publish_or_release_a_newer_claim` ed `rejected_input_abandons_the_claim_for_the_same_key` |
| `shutdownReleasesEverySlotAndReopensTheBudget` | Svuotare lo store restituisce tutti i posti | Equivalente · `clear_releases_every_slot_and_admits_a_fresh_claim`. `shutdown_releases_keys_waiters_and_outcomes` verifica il confine del server, che rimane chiuso dopo lo shutdown |
| `refusalsAreCountedWithoutLabels` | Esportare un contatore aggregato, senza ID né chiave come label | Equivalente · `scraping_an_expired_key_does_not_run_the_maintenance_it_observes` verifica la riga Prometheus esatta senza label |

| Caso Java · `IdempotencyKeyLifetimeTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `aPublishedKeyLivesAsLongAsTheExecutionCanNotAsLongAsTheOutcome` | Una chiave pubblicata segue il lifetime dell'esecuzione | Equivalente · `published_lifetime_is_max_lifetime_and_terminal_is_ttl_from_completion` |
| `aTerminalKeyLivesTtlFromCompletionNotFromPublication` | Il TTL terminale decorre dal completamento | Equivalente · `published_lifetime_is_max_lifetime_and_terminal_is_ttl_from_completion` |
| `markTerminalIsIdempotentAndDoesNotTouchUnkeyedOrPendingKeys` | Un duplicato non rinnova il TTL e un claim pendente conserva il suo stato | Equivalente · `repeated_terminal_transitions_do_not_restart_the_ttl` e `mark_terminal_ignores_pending_and_abandoned_bindings` |
| `markTerminalIgnoresAKeyThatHasSinceBeenReboundToAnotherExecution` | Il completamento vecchio non modifica la chiave della nuova esecuzione | Equivalente · `stale_execution_ids_cannot_retombstone_or_reclaim_a_newer_binding` |
| `theDefaultsAgreeWithoutBeingToldTo` | I default di retention alimentano lo store e la chiave senza override | Equivalente per composizione · `defaults_match_the_canonical_properties` e `published_lifetime_is_max_lifetime_and_terminal_is_ttl_from_completion` |

| Caso Java · `IdempotencyStoreTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `put_andGet_returnsStoredExecutionId` | La chiave restituisce l'ID pubblicato | Equivalente · `claim_publish_and_terminal_follow_the_four_states` |
| `get_withUnknownKey_returnsEmpty` | Una chiave sconosciuta non può risultare legata a un'esecuzione | Equivalente · `claim_if_matches_reports_a_missing_binding` |
| `get_withDifferentFunction_returnsEmpty` | La chiave è isolata per funzione | Equivalente · `function_and_key_form_an_unambiguous_pair` |
| `get_afterTtlExpired_returnsEmpty` | Una chiave scaduta è logicamente assente | Equivalente · `expired_binding_is_logically_absent_before_sweep` |
| `afterTtlExpired_acquireOrGet_returnsFreshClaim` | L'acquisizione dopo scadenza produce una prenotazione nuova | Equivalente · `expired_binding_is_logically_absent_before_sweep` e `background_expiry_returns_the_slot_without_requests_or_scrapes` |
| `size_returnsNumberOfEntries` | Il budget osservato corrisponde al numero di chiavi trattenute | Equivalente · `clear_releases_every_slot_and_admits_a_fresh_claim` e `caller_mutex_keeps_distinct_keys_at_the_exact_cap` |
| `eviction_removesExpiredEntries` | La manutenzione restituisce le quote delle chiavi scadute | Equivalente · `reads_do_not_sweep_and_explicit_maintenance_releases_untouched_expiry` |
| `multipleEntries_areIsolated` | La scadenza e le modifiche della singola chiave non toccano le altre | Equivalente · `review_key_contents_are_exact_and_expiry_at_equality_does_not_touch_other_keys` |

## Verifica locale

La baseline Java passa le 13 suite del package e tutte le 86 invocazioni.
DeepSeek `xhigh` ha proposto di collaudare un tentativo tardivo senza
riprodurre il setter mutabile Java. Il replay keyed verifica la
conservazione del risultato completo. La sweep amministrativa Rust
pubblica `EXECUTION_EXPIRED` e viene conteggiata una sola volta.
La compattazione degli esiti sincroni senza chiave ha un precedente
nel metodo Java `ExecutionRecord.toOutcome`.

```sh
./gradlew --offline -PjavaVersion=25 :execution-runtime:test \
  --tests 'it.unimib.datai.nanofaas.controlplane.execution.*'
cargo test --locked --offline --workspace
```
