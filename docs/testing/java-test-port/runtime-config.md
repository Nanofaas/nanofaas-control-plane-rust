# Configurazione a caldo

Sono classificati 33 metodi Java e due regole
ArchUnit dichiarate come campi. La baseline Java ha passato 35 casi.
Il worker amministrativo serializza validazione e applicazione. Possiede
revisione, ammissione delle modifiche e relative metriche. Invocazione,
coda e forecasting conservano la proprietà della rispettiva configurazione.
Gli snapshot leggono le viste di questi owner sotto la stessa serializzazione.
Il cambio di scheduler a caldo è conservato nella [decisione precedente](../../reviews/2026-12-02-startup-only-scheduler.md).

## AdminRuntimeConfigIntegrationTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `exposesNamespacedSnapshotAndPatch` | GET e PATCH pubblicano i namespace e la revisione coerente | Equivalente in null_and_invalid_limits_do_not_commit_and_valid_patch_advances_revision con confronto dello snapshot dopo il PATCH. |
| `validatesAndRejectsUnknownNamespace` | Una richiesta a un namespace sconosciuto è rifiutata | Rafforzato nella stessa prova con 404 per GET, validazione e PATCH, senza cambiamento dello snapshot. |

## ControlPlaneRuntimeConfigExtensionTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `validatesAndAppliesPositiveRateLimit` | Un rate limit positivo aggiorna l’ammissione effettiva | Equivalente in rate_change_reaches_invocation_and_admin_metrics. |
| `acceptsOnlyPositiveIntRateLimits` | Sono accettati solo rate limit interi positivi nel range | Rafforzato in null_and_invalid_limits_do_not_commit_and_valid_patch_advances_revision con zero, negativo, stringa, frazione e overflow; un decimale a valore intero viene accettato. |
| `reducesQuotaBelowOccupancyWithoutEvictionAndResumesAfterDrain` | Ridurre i limiti mantiene le prenotazioni, e nuovi ingressi riprendono dopo drenaggio | Portato al confine HTTP in shrinking_execution_quota_keeps_admitted_work_and_resumes_after_drain per la quota di esecuzione. replacing_admission_limits_preserves_existing_reservations osserva anche input canonico e waiter. |
| `validatesTheEffectiveMergedQuotaPatch` | Il PATCH parziale viene validato contro la configurazione risultante | Portato in null_and_invalid_limits_do_not_commit_and_valid_patch_advances_revision, modificando il solo limite globale sotto il per-funzione vigente. |

## RuntimeConfigRegistryTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `ordersAndExposesImmutableNamespaces` | I namespace esposti sono ordinati e le viste sono immutabili | Equivalente al confine wire. RuntimeState::snapshot crea un oggetto JSON di valori con le chiavi dei namespace compilati. Il registro generico delle estensioni è specifico Java. |
| `rejectsBlankAndDuplicateNamespaces` | Il registro rifiuta nomi vuoti o duplicati | Specifico dell’API Java di registrazione delle estensioni. Rust usa un insieme fisso di namespace, con 404 per i nomi sconosciuti. |

## RuntimeConfigServiceTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `updatesOneNamespaceAndIncrementsRevision` | Si aggiorna un namespace e la revisione avanza una volta | Equivalente in null_and_invalid_limits_do_not_commit_and_valid_patch_advances_revision. forecasting_patches_use_the_shared_revision_and_preserve_unedited_options copre anche il confine tra namespace con la feature forecasting. |
| `staleAndUnknownUpdatesHaveNoSideEffects` | Una revisione vecchia o un namespace sconosciuto non producono effetti | Rafforzato in null_and_invalid_limits_do_not_commit_and_valid_patch_advances_revision. Lo snapshot resta uguale dopo 409 e 404. |
| `failedApplyRestoresPreviousStateAndRevision` | Un apply fallito lascia stato e revisione precedenti | Portato al confine amministrativo. `scheduler_patch_reports_real_engine_refusal_without_publishing` verifica che un rifiuto reale del motore lasci invariati snapshot, revisione, epoch e prenotazioni. |
| `failedSnapshotRestoresStateWithoutAdvancingRevision` | Se lo snapshot applicativo fallisce, la revisione non avanza | Specifico del callback estensione Java. In Rust lo snapshot costruisce valori in memoria dagli owner noti; nessun callback snapshot fallibile è esposto. |
| `failedSuccessMetricRestoresStateWithoutAdvancingRevision` | Errore nelle metriche prima del commit ripristina lo stato | Specifico del meter iniettabile Java. Il worker Rust aggiorna contatori interni e un timer, senza chiamare l’exporter durante l’apply. |
| `failedFailureMetricDoesNotMaskRuntimeConfigApplyException` | Un errore nelle metriche non maschera il fallimento dell’apply | Specifico dell’eccezione Micrometer in Java. Nel worker Rust gli esiti aggiornano contatori interni e l’exporter legge una copia dei valori. |
| `rejectedUpdatesAreNotTimed` | Rifiuti di revisione o validazione non incrementano il timer | Portato con scrape in null_and_invalid_limits_do_not_commit_and_valid_patch_advances_revision, dopo un solo PATCH valido e più rifiuti. |
| `snapshotFailureOccursBeforeSchedulerCommit` | Un errore di snapshot viene prima del commit dello scheduler | Specifico dell’API prepare/snapshot/commit Java. Il worker Rust attende la pubblicazione atomica del motore prima di aggiornare la revisione. |
| `meterFailureAfterActivationDoesNotRevertOrLeaveStaleRevision` | Un errore del meter dopo l’attivazione non lascia revisione obsoleta | Specifico del meter Java. scheduler_switches_both_ways_and_null_is_a_validation_failure verifica strategia e revisione concordi dopo l’attivazione. |
| `staleRevisionNeverPreparesTheChange` | Una revisione obsoleta non prepara la modifica | Equivalente per confine HTTP e struttura. Il controllo della revisione precede validazione e switch; la suite PATCH verifica revisione e strategia immutate. |
| `invalidPatchIsRejectedWithoutPreparing` | Un PATCH invalido viene rifiutato prima della preparazione | Equivalente per confine HTTP e struttura. Un errore di validazione lascia snapshot e timer invariati. |
| `noOpPreparedUpdateStillAdvancesRevisionOnce` | Un PATCH senza cambiamenti avanza di una sola revisione | Portato in null_and_invalid_limits_do_not_commit_and_valid_patch_advances_revision con stessi valori e namespace invariati. |
| `failureInAnyOtherNamespaceDuringSnapshotLeavesRevisionAndStateUnchanged` | Il fallimento dello snapshot di un altro namespace non cambia stato o revisione | Specifico delle estensioni Java con callback fallibili. I namespace Rust sono valori tipizzati nel worker. |
| `cleanupFailureAfterSuccessfulCommitDoesNotFailTheUpdate` | Un errore nel cleanup dopo commit non annulla il successo | Specifico della fase close di PreparedRuntimeConfigChange. Il motore Rust pubblica la strategia e rilascia il vecchio indice senza il callback Java. |
| `schedulerExtensionSnapshotReflectsControl` | Lo snapshot scheduler riflette il motore attivo | Equivalente in scheduler_switches_both_ways_and_null_is_a_validation_failure. |
| `schedulerExtensionRejectsMissingOrUnavailableTarget` | Target mancante o non disponibile viene rifiutato | Equivalente nella stessa prova, null e strategia non registrata danno 422. |
| `schedulerExtensionPrepareCommitsThroughControlOnly` | Commit, attivazione e pubblicazione passano tramite il controllo dello scheduler | Equivalente per composizione tra scheduler_switches_both_ways_and_null_is_a_validation_failure e switching_both_directions_preserves_ready_delayed_and_equal_deadline_order. |

## SchedulerRuntimeConfigIntegrationTest.WithSchedulerControl

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `exposesSchedulerNamespaceAndSwitchesStrategy` | Il namespace espone e cambia la strategia | Equivalente in scheduler_switches_both_ways_and_null_is_a_validation_failure. |
| `rejectsIncompleteRequestWith400` | Richieste incomplete producono 400 | Portato nella stessa prova con valori o revisione mancanti. |
| `rejectsStaleRevisionWith409` | Revisione obsoleta produce 409 | Portato nella stessa prova prima di ogni switch valido. |
| `rejectsUnknownStrategyWith422` | Strategia sconosciuta produce 422 | Equivalente nella stessa prova. |
| `refusalBeforeCommitReturns503WithNoCommit` | Rifiuto del motore prima dell’attivazione dà 503 e conserva revisione e strategia | Portato. `scheduler_patch_reports_real_engine_refusal_without_publishing` supera di una prenotazione il limite di ricostruzione e verifica il 503 con il motivo effettivo, nessuna revisione pubblicata e tutte le prenotazioni conservate. |
| `patchDoesNotCompleteBeforeActivation` | Il PATCH risponde dopo l’attivazione | Portato. `scheduler_patch_waits_for_the_engine_to_activate` trattiene il motore prima dell’attivazione, verifica che il PATCH sia ancora pendente e che strategia, epoch e revisione siano quelli iniziali. Rilasciato il motore, il 200 conferma nuova strategia e revisione 1. |
| `rejectsWhenAdminExecutorIsSaturatedWith503` | La coda amministrativa satura rifiuta con 503 | Equivalente nella prova deterministica two_changes_are_admitted_and_a_disconnected_waiter_does_not_cancel_its_change; si controllano la terza richiesta e il commit della prima. |

## SchedulerRuntimeConfigIntegrationTest.WithoutSchedulerControl

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `schedulerNamespaceIsAbsentWith404` | Senza modulo di coda il namespace scheduler è assente | Equivalente in scheduler_namespace_needs_a_built_queue. |

## ArchitectureTest

| Caso Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `does_not_depend_on_other_modules` | Il modulo Java non dipende da altri moduli | Specifico dei confini Gradle e SPI Java. Il worker Rust è dentro il control plane e riceve gli owner dichiarati nel contratto architetturale. |
| `does_not_depend_on_core_implementations` | Il modulo Java dipende da contratti e non da implementazioni core | Specifico della separazione Java. Nel contratto Rust runtime_config usa invocation e QueueRuntime per pubblicare le rispettive modifiche. I controlli delle dipendenze Cargo non costituiscono una scansione equivalente di questo modulo. |

## Riproduzione locale

```sh
./gradlew --offline -PjavaVersion=25 :control-plane-modules:runtime-config:test
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features runtime-config --test runtime_config
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features runtime-config,async-queue,sync-queue --lib runtime_config
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features runtime-config,async-queue,sync-queue --test runtime_config
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features runtime-config,async-queue,sync-queue --lib scheduler_switch
```
