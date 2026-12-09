# Pool HTTP di dispatch e configurazione del client

I 22 metodi hanno passato la suite Java. Le prove Rust osservano
destinazioni, connessioni e richieste in attesa attraverso le metriche
pubbliche, il numero di socket accettati e l’EOF sul server di prova.
Il [fixture TLS locale](../http-pool-tls-progress.md#probe-contract)
ha passato cinque esecuzioni separate, inclusi riuso del socket
fidato, CA o hostname non validi e cancellazione dell’handshake.

| Metodo Java | Invariante ed evidenza Rust |
| --- | --- |
| `DispatchConnectionPoolTest.closeCancelsTheSingleOwnedInactivePoolTaskAndTerminatesItsScheduler` | Equivalente al confine del lifecycle · `maintenance_close_and_pool_drop_terminate_without_self_retention` verifica la terminazione del task Rust e l’assenza di riferimenti che tengano vivo il pool. |
| `DispatchConnectionPoolTest.closeRemovesAggregateMetersAndTheSameRegistryCanBeReused` | Specifico del registro Micrometer per la rimozione e nuova registrazione dei meter. `pool_aggregate_gauges_cover_lifecycle_in_both_profiles` verifica il ritorno a zero sullo stesso endpoint Prometheus al ritiro dell’ultima destinazione. |
| `DispatchConnectionPoolTest.applicationContextOwnsOneAggregatePoolAndExportsItsProvider` | Specifico dei bean Spring. Le prove HTTP di budget e lifecycle esercitano l’unico pool posseduto dal runtime delle invocazioni. |
| `DispatchConnectionPoolTest.oneOwnerAggregatesPoolPopulationConnectionsAndPendingAcquisitions` | Equivalente · `pool_aggregate_gauges_cover_lifecycle_in_both_profiles` e `connecting_reservation_counts_as_allocated_not_acquired` fanno crescere e rientrare i contatori mentre le richieste attraversano il pool. |
| `DispatchConnectionPoolTest.repeatedCloseIsIdempotentAndDrainsOwnedPools` | Equivalente per composizione · `close_pool_fails_new_and_pending_and_drops_idle_only` osserva acquisizioni e socket mentre `shutdown_closes_idle_and_held_transports_while_state_clone_lives` verifica il drenaggio all’arresto. |
| `DispatchConnectionPoolTest.idleTimeoutPhysicallyClosesTheConnectionBeforeTheNextRequest` | Equivalente · `idle_sweep_closes_peer_and_accounts_after_io_drop` verifica l’EOF prima della richiesta successiva. `configured_eviction_and_inactive_timers_dispose_real_idle_connections` esercita le opzioni del binario reale. |
| `DispatchConnectionPoolTest.configuredMaximumLifetimePhysicallyReplacesTheConnection` | Equivalente · `configured_max_life_time_forces_a_real_reconnection` osserva la seconda connessione. |
| `DispatchConnectionPoolTest.zeroMaximumLifetimeLeavesTheConnectionReusable` | Equivalente · `zero_max_lifetime_disables_expiry` fa avanzare il clock e verifica il riuso. |
| `DispatchConnectionPoolTest.historicalDestinationPoolsDisappearAfterDrainAndTheEvictionWindow` | Equivalente · la prova dei timer configurati osserva EOF e destinazioni a zero. `inactive_empty_clock_starts_at_first_empty_scan` copre il calcolo della finestra. |
| `DispatchConnectionPoolTest.callerCancellationRemovesThePhysicalPendingAcquire` | Equivalente a livello trasporto · `pending_cancellation_removes_queue_entry` cancella la future mentre la connessione attiva è occupata e verifica l’assenza di una seconda richiesta. |
| `DispatchConnectionPoolTest.numericEndpointRemovalDeregistersTheAlreadyDisposedNettyPool` | Equivalente per composizione · `approved_url_normalization_shares_textual_ip_reference` controlla la chiave numerica e il ritiro. `retirement_fails_old_pending_and_keeps_borrowed_request_alive` verifica una nuova connessione sullo stesso indirizzo dopo la rimozione. Il controllo riflessivo sulla mappa Netty è specifico di Java. |
| `DispatchConnectionPoolTest.acquisitionTimeoutRemovesThePhysicalPendingAcquire` | Equivalente · `pending_timeout_removes_queue_entry` verifica la rimozione dalla coda. `configured_pending_acquire_timeout_is_used_by_a_real_dispatch` esercita il timeout configurato e l’unico invio attivo. |
| `DispatchConnectionPoolTest.functionTimeoutCancelsThePhysicalRequestAndDrainsTheConnection` | Equivalente per composizione · `active_cancellation_closes_peer_tcp` prova l’EOF. `timeout_and_dispatch_failure_release_the_reader_guard` prova `EXTERNAL_TIMEOUT` e il rilascio del reader di produzione. |
| `DispatchConnectionPoolTest.responseErrorDrainsItsBodyAndReturnsTheConnectionToThePool` | Portato · `drained_chunked_error_returns_its_socket_to_the_pending_dispatch` trattiene il secondo chunk di un 500 e osserva un’acquisizione pendente. Dopo il 502 pubblico la richiesta in attesa passa sullo stesso socket. |
| `DispatchConnectionPoolTest.functionServiceRemovalDisposesTheOldEndpointBeforeReregistration` | Equivalente per composizione · `retirement_fails_old_pending_and_keeps_borrowed_request_alive` verifica ritiro, sopravvivenza della richiesta attiva e nuova allocazione; `shared_address_survives_one_delete_and_last_delete_closes_idle_socket` verifica l’EOF dell’ultima connessione inattiva. |
| `DispatchConnectionPoolTest.errorCancellationAndAcquireTimeoutReleaseIsolatedClientBuffers` | Specifico dell’allocatore Netty per il conteggio dei byte allocati. Le prove Rust verificano su percorsi distinti la restituzione della lease dopo l’errore, la cancellazione TCP e il rilascio dei riferimenti all’input. |
| `HttpClientPoolTest.theConfiguredConnectionBudgetReachesTheProvider` | Equivalente · `pool_pending_limit_refuses_third_without_another_upstream_request` verifica il limite con il dispatcher reale e un solo invio mentre lo slot è occupato. |
| `HttpClientPoolTest.theProviderIsDisposedWhenTheContextCloses` | Equivalente · `shutdown_closes_idle_and_held_transports_while_state_clone_lives` verifica che lo shutdown chiuda sia l’idle sia l’attiva anche se un altro riferimento allo stato sopravvive. |
| `HttpClientPropertiesTest.constructor_withNullValues_appliesDefaults` | Equivalente · `canonical_pool_defaults_are_dumped` e `published_java_binder_oracle_rows_match_startup_normalization` verificano i valori del binario, incluso il limite dei byte della risposta. |
| `HttpClientPropertiesTest.constructor_withNonPositiveValues_appliesDefaults` | Equivalente · `http_pool_nonpositive_values_fall_back_like_java` verifica il fallback al confine del parser. |
| `HttpClientPropertiesTest.constructor_withPositiveValues_keepsProvidedValues` | Equivalente · `canonical_pool_cli_overrides_environment_and_last_occurrence_wins` verifica valori positivi espliciti del binario e precedenza degli ingressi. |
| `HttpClientPropertiesTest.pendingAcquireMaxCount_defaultsToTwiceTheConfiguredConnections` | Equivalente · `http_pool_pending_capacity_derives_and_rejects_signed_overflow` verifica la derivazione e il rifiuto all’avvio se il limite derivato supera il dominio ammesso. |

## Riproduzione

```sh
# Java, dalla copia di riferimento con JDK 25
./gradlew --no-daemon --offline -PjavaVersion=25 \
  -PcontrolPlaneModules=async-queue,sync-queue,offload :control-plane:test \
  --tests '*DispatchConnectionPoolTest' --tests '*HttpClientPoolTest' --tests '*HttpClientPropertiesTest'

# Rust, dalla radice del port
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --test http_pool_lifecycle --test http_pool_transport --test http_pool_configuration
cargo test --locked --offline --no-default-features -p nanofaas-control-plane --lib http_pool
cargo test --locked --offline --no-default-features -p nanofaas-control-plane \
  --test input_reference_capacity timeout_and_dispatch_failure_release_the_reader_guard
python3 scripts/check_http_pool_tls_local.py --test-binary /path/to/core-library-test-binary
```
