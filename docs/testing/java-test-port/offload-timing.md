# Offload one-shot, griglia e qualificazione temporale

Questa scheda copre i 20 metodi di
`OneShotTimingQualificationTest`. L’owner degli epoch serializza
configurazione e scheduler. La griglia UTC attribuisce le etichette
delle finestre. I deadline fisici usano il clock monotono. La
qualificazione legacy v1 conserva campioni per una specifica
configurazione, un profilo e un insieme di peer.

Il confronto iniziale passa tutti i 20 metodi Java e i cinque test
Rust del filtro `legacy_schedule`. La prova di distribuzione
`legacy-scheduled` in
[`check_managed_one_shot_v2.py`](../../../tools/java-oracles/recipe-producer/check_managed_one_shot_v2.py)
contiene già il passaggio HTTP da 19 a 20 campioni validi.
È un riferimento per le nuove prove locali. In questo incremento
sono stati eseguiti i test Java e Rust, mentre la prova di
distribuzione è stata esaminata nel sorgente.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `OneShotTimingQualificationTest.rejectsGridChangeAfterFirstScheduledEpoch` | La prima attivazione automatica fissa la griglia | Portato · `offload_v1_freezes_the_grid_and_resumes_at_the_next_automatic_epoch` attende `PREPARED`, osserva 409 variando separatamente anchor e periodo, accetta un nuovo `cloudUri` a griglia invariata e verifica l’epoch automatico successivo con finestra e revisione attese. La fixture Java usa un profilo equivalente per esercitare l’aggiornamento sulla stessa griglia. |
| `OneShotTimingQualificationTest.fractionalPeriodCreatesContiguousWindows` | Un periodo frazionario ha finestre contigue e della durata esatta | Portato al confine della griglia · `fractional_windows_stay_contiguous_beyond_i64_nanoseconds` verifica il termine della finestra e l’inizio della successiva al nanosecondo. |
| `OneShotTimingQualificationTest.scheduleWindowRespectsAnchorLeadAndExactStartBoundary` | Il lead apre la candidatura, l’istante di avvio è già escluso | Equivalente · `candidate_skips_pre_anchor_and_windows_that_already_started` e la prova frazionaria ai limiti esatti di un nanosecondo. |
| `OneShotTimingQualificationTest.largeEpochKeepsPrecisionWithoutConvertingDeltaToNanos` | Le finestre lontane non perdono precisione né dipendono da un delta i64 | Portato entro l’intervallo UTC Rust · `fractional_windows_stay_contiguous_beyond_i64_nanoseconds` usa l’epoch 500.000.000. L’epoch Java 1.000.000.000.000 con lo stesso periodo eccede il range di `jiff::Timestamp` e rimane uno scostamento. |
| `OneShotTimingQualificationTest.outOfRangeWindowAndEpochFailExplicitly` | Indice o fine finestra fuori intervallo vengono rifiutati | Portato al confine della griglia · `legacy_windows_reject_unrepresentable_epochs_and_endpoints` verifica entrambi. Rust restituisce assenza di candidato al selector. Il controllo HTTP del motivo dettagliato resta separato. |
| `OneShotTimingQualificationTest.failedAutomaticClaimAndLifecycleChangesDoNotUnfreezeGrid` | Anche una claim fallita e un cambio di stato conservano la griglia fissata | Portato per composizione · `failed_first_claim_keeps_the_grid_and_rejects_a_changed_revision` esercita claim assegnata e drain con riapertura sullo stesso owner. `offload_v1_failed_automatic_claim_keeps_the_grid_across_disable_and_resume` osserva il fallimento dell’epoch 0 senza clock sano, disabilita il timer via PUT, verifica 409 e snapshot intatto sul cambio di anchor, poi fornisce un campione di clock e riabilita la stessa griglia alla revisione 4. L’epoch 1 produce `PREPARED` e l’epoch 0 conserva il solo evento censurato. |
| `OneShotTimingQualificationTest.sameGridCanResumeAfterAnAutomaticEpochAdvancedTheFence` | Riattivare la stessa griglia è lecito, mentre una candidatura precedente a un epoch manuale è respinta | Portato · `offload_v1_freezes_the_grid_and_resumes_at_the_next_automatic_epoch` disabilita e riabilita la griglia dopo la prima preparazione, osserva l’epoch automatico 1 alla revisione 6, disabilita di nuovo e prepara l’epoch manuale 20 alla revisione 7. La PUT di riattivazione restituisce 409, conserva lo snapshot e l’epoch automatico mantiene un solo evento. |
| `OneShotTimingQualificationTest.gridCanChangeBeforeFirstAutomaticClaim` | Prima della prima claim la configurazione può scegliere una nuova griglia | Portato · `offload_v1_freezes_the_grid_and_resumes_at_the_next_automatic_epoch` tiene fermo il timer monotono durante le PUT, cambia anchor e periodo e osserva la revisione 3. Il forecast della prima finestra corrisponde alla nuova griglia e produce `PREPARED`. Il riferimento Java è intermittente perché il timer della fixture può effettuare la prima claim tra le due configurazioni. [Issue Java #356](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/356). |
| `OneShotTimingQualificationTest.staleRevisionRemainsARevisionConflict` | Un aggiornamento con revisione vecchia lascia intatto lo snapshot corrente | Equivalente · `publication_checks_live_capabilities_and_keeps_acquired_revisions` verifica il conflitto di revisione. |
| `OneShotTimingQualificationTest.manualEpochFenceRejectsAStaleScheduledCandidate` | L’ultimo epoch manuale respinge candidature automatiche precedenti | Portato al confine dell’owner · `qualification_excludes_closed_windows_and_respects_the_manual_fence` verifica prima la qualificazione, poi imposta il limite manuale a 19 e confronta i candidati 18, 19 e 20. Solo 20 supera la validazione. |
| `OneShotTimingQualificationTest.cannotEnableSchedulingDuringAnActiveManualPreparation` | Attivare lo scheduler durante prepare manuale deve essere respinto | Portato · [prova Rust](#put-durante-una-preparazione-manuale-v1). La PUT già qualificata riceve HTTP 409 prima della fine della preparazione. La revisione resta 1 e un nuovo tentativo dopo la preparazione riesce. Il riferimento Java passa. |
| `OneShotTimingQualificationTest.scheduledGridUpdateCannotBypassManualFenceBeforeFirstClaim` | Una nuova griglia non può usare l’assenza di una claim per oltrepassare il limite manuale | Portato · `moving_the_grid_before_the_first_claim_cannot_bypass_the_manual_fence` semina una configurazione qualificata e nessuna claim automatica. La griglia corrente propone 20, quella spostata propone 19. Il candidato 19 supera la validazione iniziale, poi la PUT con revisione corrente restituisce 409 quando l’ultimo epoch manuale è 19. Lo snapshot resta identico. |
| `OneShotTimingQualificationTest.stoppedTickCannotResumePreparationAcrossLifecycleChanges` | Un tick trattenuto prima della preparazione deve abbandonare il lavoro dopo lo stop | Portato · `offload_v1_shutdown_fences_a_tick_held_before_input_capture` blocca il tick prima del freeze. `offload_v1_shutdown_joins_a_tick_held_in_input_freeze_then_restarts` lo blocca durante il freeze. In entrambi i casi lo shutdown impedisce nuove osservazioni Docker e non registra l’epoch tra i campioni. Il successore prepara la finestra successiva sulla stessa griglia e riusa la replica registrata. |
| `OneShotTimingQualificationTest.stopCancelsAnAlreadySubscribedScheduledPreparation` | Lo stop cancella la preparazione automatica in corso e libera lo stato busy | Portato · [prova Rust](#stop-durante-unasta-automatica-v1). Lo stop cancella l’attesa del peer prima della scadenza, libera `busy` e registra `CANCELLED`. Il riferimento Java passa. |
| `OneShotTimingQualificationTest.frozenGridReturnsHttp409WithoutConsumingRevision` | Cambiare una griglia fissata restituisce 409 e mantiene la revisione | Portato · `failed_first_claim_keeps_the_grid_and_rejects_a_changed_revision` invia una PUT V1 con revisione corrente e candidato qualificato. Il router restituisce 409 `ONE_SHOT_CONFLICT` e l’owner conserva lo stesso snapshot. |
| `OneShotTimingQualificationTest.firstTickAndConfigurationRaceKeepOneConsistentGrid` | Prima claim e aggiornamento producono uno solo dei due esiti seriali e ne usano la stessa revisione | Portato tramite due ordini controllati · `offload_v1_freezes_the_grid_and_resumes_at_the_next_automatic_epoch` accetta una PUT prima del tick con entrambe le griglie nella finestra di lead. Quindi trattiene il probe di readiness della preparazione automatica e invia una seconda PUT con la revisione corrente. L’aggiornamento durante il probe riceve 409 e conserva lo snapshot. Il primo piano attivo pubblica revisione 3 e l’intervallo UTC della PUT accettata. |
| `OneShotTimingQualificationTest.onlyTwentyCompleteSuccessfulSamplesQualifyScheduling` | Diciannove campioni sono insufficienti, venti possono qualificare con margine | Equivalente per composizione · `qualification_requires_complete_samples_and_strict_margin` verifica le soglie del margine. `offload_v1_degraded_samples_do_not_qualify_but_prepared_samples_do` verifica via HTTP che una preparazione completa dopo 19 campioni accetti la PUT e pubblichi la revisione 2. |
| `OneShotTimingQualificationTest.degradedAndDeadlineOutcomesRemainCensoredAndDoNotQualify` | Un esito degradato o scaduto è censurato e non qualifica lo scheduler | Portato per composizione · `offload_v1_auction_deadline_censors_the_failed_preparation` parte da 19 campioni e fa scadere un’asta con un peer simulato. `offload_v1_degraded_samples_do_not_qualify_but_prepared_samples_do` confronta due istanze indipendenti con 19 campioni ciascuna e una replica desiderata. Con zero repliche pronte l’evento è `DEGRADED` e censurato. Con una replica pronta è `PREPARED` e non censurato. Per scadenza e degrado la PUT resta respinta per campioni insufficienti alla revisione 1. La preparazione completa qualifica la stessa policy e pubblica la revisione 2. |
| `OneShotTimingQualificationTest.solverAndNegotiationPolicyChangesRequireFreshQualification` | Cambiare limiti del solver, round o budget invalida i campioni | Portato · `qualification_is_bounded_and_invalidated_by_inputs` cambia un campo alla volta da una baseline qualificata. |
| `OneShotTimingQualificationTest.peerIncarnationAndProfileChangesInvalidateMeasuredSamples` | Dopo un profilo o peer differente i campioni vecchi non qualificano | Equivalente al confine dei campioni · `qualification_is_bounded_and_invalidated_by_inputs` confronta hash del profilo e insieme di peer e verifica il reset della serie. |

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue \
  -p nanofaas-control-plane --lib legacy_schedule
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue \
  -p nanofaas-control-plane --lib offload_
```

## Metriche Prometheus della preparazione

Il test Java `oneShotAndPeerMetersKeepTheirPrometheusNamesInEveryProfile`
verifica l’export Micrometer nei profili BASIC, ADVANCED e SOAK. Il
contatore `nanofaas_oneshot_epochs_total` usa il tag `status` con l’esito
della preparazione. I timer `nanofaas_oneshot_operational_seconds`,
`nanofaas_oneshot_solver_seconds` e `nanofaas_oneshot_auction_seconds`
espongono `_count`, `_sum` e `_max` in tutti e tre i profili, senza bucket.
L’ultimo usa il `status` della negoziazione. Il solver somma le durate
riportate da ogni esecuzione della soluzione, incluse quelle fallite.

`offload_v1_freezes_the_grid_and_resumes_at_the_next_automatic_epoch`
verifica metrica e profilo dopo preparazioni manuali e automatiche.
`offload_v1_auction_deadline_censors_the_failed_preparation` e
`offload_v1_degraded_samples_do_not_qualify_but_prepared_samples_do`
verificano che `FAILED` e `DEGRADED` non alimentino il timer operativo.
`offload_v2_manual_history_hands_off_to_one_monotonic_activation` distingue
la negoziazione V2 dalla successiva attivazione. Solo una preparazione
`PREPARED` alimenta il timer operativo.

Rust verifica la finestra, il fence dell’epoch e la disponibilità degli
input prima di costruire l’asta. Una preparazione respinta a questo
confine non produce timer dell’asta o del solver. Java può produrre un
`EpochOutcome` sintetico `FAILED` o `DEADLINE` in alcune di queste
condizioni, per esempio quando la richiesta V1 ripete un epoch già
negoziato. Le serie Rust contano gli esiti dell’asta effettivamente
costruita e della preparazione conseguente. La cancellazione durante lo
stop conserva la semantica distinta degli eventi.

## PUT durante una preparazione manuale V1

Il riproduttore semina 20 campioni completi con lo stesso profilo,
gli stessi parametri e lo stesso peer della preparazione manuale.
Il peer simulato trattiene la risposta durante una preparazione
manuale. Una PUT già qualificata con 20 campioni risponde HTTP 409
mentre l’asta è ancora in corso e lascia intatta la revisione 1.
Dopo la scadenza, la stessa PUT risponde 200 e raggiunge la revisione 2.
La prova con 19 campioni invia la PUT dopo la preparazione e verifica
il rifiuto per mancata qualificazione.

La PUT che richiede lo scheduling V1 usa il permesso già condiviso
dalle operazioni amministrative. L’owner lo mantiene fino
all’aggiornamento della configurazione anche se il client si disconnette.
Durante la preparazione Rust verifica l’occupazione prima dei vincoli
di qualificazione, che Java controlla per primi.

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue \
  -p nanofaas-control-plane --lib \
  offload_v1_rejects_enabling_scheduling_during_manual_preparation
```

## Stop durante un’asta automatica V1

Il test usa l’owner Rust reale, 20 campioni di qualificazione e
un peer simulato che non risponde. Lo stop termina entro 100 ms
virtuali, prima dei budget di due secondi per l’asta e tre per il
peer. Il canale del peer risulta chiuso, `busy` vale `false`,
il piano attivo è vuoto e il report contiene un evento censurato
`CANCELLED`. Lo stop annulla l’attesa di rete dell’asta V1.
L’owner completa il drain delle repliche già acquisite.

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue \
  -p nanofaas-control-plane --lib \
  offload_v1_shutdown_cancels_an_automatic_auction_in_flight
```

## Stop prima dell’acquisizione degli input

La prima prova Rust trattiene il secondo accesso all’identità del
peer prima del freeze. Lo stop chiude subito la pubblicazione. Al
rilascio il tick termina senza congelare input, contattare Docker o
registrare un campione di qualificazione.

La seconda prova trattiene il registro durante il freeze reale.
L’owner completa la lettura bloccante e scarta lo snapshot prima
dell’asta. Il successore prepara l’epoch 1 sulla stessa griglia UTC
con un nuovo campione di clock e riusa `id-a`. Il risultato dell’epoch 0
resta vuoto in entrambi i registri eventi.

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue \
  -p nanofaas-control-plane --lib \
  offload_v1_shutdown_fences_a_tick_held_before_input_capture
```
