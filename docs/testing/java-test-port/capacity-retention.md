# Capacità e conservazione delle esecuzioni nel control plane

Confronto dei 16 metodi nei package `capacity` ed `execution` del
modulo Java `platform/control-plane`. I test dei package omonimi
nella libreria `platform/libs/execution-runtime` hanno voci proprie
nell'inventario.

## Capacità e identità

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `FunctionGenerationTest.twoIncarnationsOfTheSameNameAreDifferentIdentities` | L'identità cambia alla ricreazione. La generazione precedente non può sostituire quella attiva | Portato per l'uguaglianza in `generation_identity_includes_name_and_incarnation`. `only_the_active_generation_admits_and_old_release_does_not_touch_replacement` verifica già la progressione e il blocco della generazione vecchia |
| `FunctionGenerationTest.generationsOfDifferentFunctionsNeverSupersedeEachOther` | Una generazione appartiene alla sua funzione, anche a parità di numero | Portato per l'uguaglianza. `a_lease_releases_only_its_own_registry_and_generation` verifica che la lease non rilasci capacità altrui. Rust non espone il predicato Java `supersedes` e la generazione mancante è rappresentata da `Option` ai confini che la ammettono |
| `FunctionGenerationTest.anIdentityWithoutANameOrAnIncarnationIsRejected` | Rifiutare nomi vuoti o composti da spazi e numero zero | Equivalente · `generation_validation_matches_the_java_record` e `fresh_generation_is_active_and_empty`. Il costruttore Rust accetta una stringa non nullable |
| `FunctionGenerationTest.theTextualFormIsDiagnosticOnly` | Fissare il formato diagnostico Java `echo#7` | Specifico Java · Rust usa `Debug` e usa i campi dell'identità per il comportamento |
| `InvocationCapacityConfigurationTest.invalidBoundPropertiesAbortContextStartup` | Rifiutare la configurazione quando il limite per funzione supera il limite globale | Equivalente · `capacity_limits_stay_strict_and_pairs_are_validated` esercita il parser di produzione con proprietà Java, CLI e ambiente |
| `InvocationCapacityConfigurationTest.configuredExecutionCanonicalAndWaiterOwnersAllDrainToZero` | Il completamento restituisce la capacità logica, i byte di input e il posto del waiter | Equivalente · `soak_metrics_track_live_owners_and_release_after_completion` osserva tutte e tre le risorse attraverso il router di gestione prima e dopo il completamento HTTP |

## Scadenza e lifecycle

| Caso Java · `ExecutionExpiryOwnershipTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `expiredOutcomesArePhysicallyRemovedWithoutFurtherStoreActivity` | La manutenzione riscuote l'esito scaduto senza letture che ripuliscano lo store | Equivalente · `background_expiry_returns_the_slot_without_requests_or_scrapes` verifica che esito e chiave spariscano usando uno snapshot passivo. `scraping_metrics_does_not_perform_retention_maintenance` controlla il caso senza manutenzione |
| `cancelledTimersLeaveNoQueuedTasksAndContextCloseOwnsShutdown` | La cancellazione non trattiene timer per record e la chiusura attende il manutentore | Specifico JVM per la coda del timer · Rust usa una scansione periodica senza timer di retention per record. `background_retention_expires_unstarted_execution_without_requests` esercita l'avvio e il join della manutenzione posseduta da `AppState`. `shutdown_accepts_its_own_late_attachment_cancellation` verifica separatamente che il join osservi la distruzione di un task di esecuzione cancellato |
| `abandonedExecutionsStillExpireWithoutTraffic` | Un record ammesso che non ha mai iniziato il dispatch viene rimosso autonomamente alla scadenza | Portato · `background_retention_expires_unstarted_execution_without_requests` osserva il record ancora presente con scadenza trascorsa, poi la notifica al waiter, la rimozione del record e il codice `EXECUTION_EXPIRED` anche nell'esito compatto conservato dopo un tick. Non invoca la sweep né il lookup HTTP |
| `maintenanceAndExpiryNotificationsRunOnTheOwnedExpiryThread` | Scadenza e notifica sono responsabilità della manutenzione configurata | Equivalente per l'ownership · la nuova prova verifica la notifica e attende il task posseduto dallo stato. Il nome e l'identità di un thread Java non si applicano ai task Tokio |
| `abandonedKeyClaimsLeaveNoCancelledTimersInTheCommonPool` | Un rifiuto dopo la prenotazione di una chiave non accumula timer cancellati | Specifico JVM · in Rust non vengono creati timer di retention per chiave. `stale_tokens_cannot_publish_or_release_a_newer_claim` verifica la sicurezza dei token e `repeated_keyed_batches_drain_keys_results_and_execution_ownership` il drenaggio di risorse dopo carico ripetuto |
| `theConfiguredStoreTombstonesAKeyWhenItsExecutionSettles` | Il completamento conserva il legame della chiave anche quando l'esito non è più disponibile | Equivalente · `byte_evicted_result_keeps_key_tombstone_and_replay_returns_gone` usa il server configurato, riceve 410 con lo stesso ID al replay e 404 al lookup dell'esito espulso |

## Binding dello store

| Caso Java · `ExecutionStoreBindingTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `absentPropertiesKeepRuntimeDefaults` | L'assenza di proprietà mantiene i default effettivi | Equivalente · `defaults_match_the_canonical_properties` verifica TTL 5m, sync TTL 30s, lifetime 30m e budget predefiniti |
| `partialPropertiesBindDurationsAndRetainNormalization` | Le durate esplicite vengono legate, il TTL sincrono viene limitato e il budget è derivato dal numero di esiti | Equivalente · `canonical_duration_inputs_preserve_precision_and_clamp_sync_ttl_exactly` e `canonical_environment_configures_existing_limits_and_derived_outcome_bytes` verificano i due effetti via `--dump-config`, compresa la derivazione a 116 byte per esito |
| `explicitByteBudgetOverridesDerivedBudget` | Un limite esplicito in byte prevale sul calcolo derivato | Equivalente · `canonical_count_normalization_and_explicit_byte_budget_follow_java` verifica la precedenza anche quando il calcolo derivato eccederebbe il limite numerico |
| `infoReportsNormalizedRetention` | Il report interno Java mostra le durate dopo la normalizzazione | Copertura equivalente per la diagnostica · `canonical_duration_inputs_preserve_precision_and_clamp_sync_ttl_exactly` verifica i valori effettivi via `--dump-config`. La configurazione standard Java espone health e Prometheus e il test originale chiama direttamente il contributore `Info` |

La nuova prova di scadenza usa il tempo virtuale di Tokio per il tick
e modifica solo il timestamp di ammissione nel fixture, perché i
deadline dello store usano l'orologio monotono standard. La verifica
attende la notifica su un canale e ispeziona l'esito solamente dopo la
rimozione. I contatori letti prima dell'attesa sono passivi.
