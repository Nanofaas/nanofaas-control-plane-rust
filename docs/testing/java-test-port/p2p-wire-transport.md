# P2P discovery, codec e trasporto

Il listener possiede frame e connessioni. Il codec converte i soli
messaggi tipizzati usati dal prodotto. La membership decide a quale
incarnazione appartiene una risposta e il client applicativo possiede
il budget delle richieste. Le fixture di byte, il trasporto TCP e la
consegna agli handler costituiscono tre confini di verifica.

## Parità dell’API applicativa

Con la feature `p2p-discovery`, dopo l’avvio del server
`AppState::peer_messaging()` restituisce un client del servizio
configurato. Il client offre `request`, `send`, `broadcast`,
`subscribe` e `subscribe_scoped`. Il sottoscrittore riceve l’ID del
mittente e i byte del messaggio. Il token `PeerSubscription`
mantiene la registrazione fino a `close()` o alla sua distruzione.
Un callback già accettato dal dispatch può terminare dopo la chiusura.

- `send` risolve il peer attivo all’esecuzione, restituisce un errore
  per un peer inattivo o ignoto e termina dopo l’invio senza attendere
  una risposta applicativa.
- `broadcast` sceglie i destinatari attivi all’esecuzione. Il risultato
  conta i destinatari selezionati anche se singoli invii falliscono.
  Rust invia in sequenza in un solo posto del budget di invio della
  membership e riusa la stessa busta. In Java gli invii possono procedere
  in parallelo. Un peer lento può quindi ritardare i successivi in Rust.
- La membership mantiene la responsabilità per identità e ammissione.
  Payload, invii fisici e callback restano limitati. I topic applicativi
  vuoti o con prefisso `p2p.` vengono rifiutati al confine pubblico.
- Le prove distinguono la consegna Rust–Rust dalla compatibilità
  della busta Java–Rust e controllano l’assenza di una risposta a un
  messaggio unidirezionale.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features p2p-discovery --lib p2p_
```

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `PeerClusterCodecTest.applicationMessageRoundTrips` | Topic, sender, ruolo e corpo restano uguali | Equivalente · `decodes_java_request_reply_and_send_fixtures` e `rust_encodes_application_messages_like_the_java_fixtures` confrontano campi e byte. |
| `PeerClusterCodecTest.scalecubeSystemTypesStillPass` | Le strutture di membership usate dal cluster attraversano il codec | Equivalente per i messaggi usati · le fixture `captured_java_sync_and_ack_round_trip_exactly`, `captured_java_membership_gossip_round_trips_exactly`, `captured_java_metadata_round_trips_exactly` e `captured_java_direct_ping_and_ack_round_trip_exactly`. |
| `PeerClusterCodecTest.messageWithoutDataRoundTrips` | Il messaggio generico Java può avere corpo null | Specifico Java per il qualificatore generico. `resolves_string_references_and_normalizes_null_payload` verifica il corrispondente corpo applicativo assente sulla via tipizzata. |
| `PeerClusterCodecTest.absurdHeaderCountIsRejectedWithoutAllocating` | Il numero di header viene validato prima della lettura della tabella | Equivalente · `bounds_the_header_count_before_reading_names`. |
| `PeerClusterCodecTest.externalizableCollectionCountsAreCheckedBeforeAllocation` | I contatori delle collezioni protocollari limitano la decodifica prima della riserva | Portato · `membership_collection_bounds_are_checked_in_sync_ack_and_gossip` verifica il rifiuto specifico di 10.001, MAX_INT e −1 nelle tre buste. `membership_collections_accept_the_exact_shared_limit` verifica che tutte e tre decodifichino 10.000 voci. Nel decoder il controllo precede la prenotazione del vettore. |
| `PeerClusterCodecTest.nestedMessageHeadersAreBoundedToo` | Anche il messaggio incluso nella struttura di gossip applica i limiti | Portato sulla busta tipizzata del gossip di membership · `rejects_extra_headers_inside_a_membership_gossip_entry` ricostruisce il frame ScalaCube valido e, aggiungendo un header al solo messaggio interno, verifica l’errore sul relativo conteggio. Java esercita una busta annidata generica. |
| `PeerClusterCodecTest.largeMembershipIncarnationsAreNotTreatedAsCollectionCounts` | Un’incarnazione grande rimane una versione della membership | Portato · `maximum_incarnation_is_preserved_in_membership_messages` imposta MAX_INT sui record ottenuti dalle catture Java e verifica codifica, decodifica e conservazione esatta del valore per sync, syncAck e gossip. |
| `PeerClusterCodecTest.classesOutsideTheAllowListAreRejected` | Solo le classi usate dai messaggi previsti sono ammesse | Equivalente alla superficie Rust · `rejects_wrong_class_descriptors_trailing_bytes_and_truncation` e `decoding_rejects_truncation_and_an_invalid_membership_class` verificano descrittori estranei nei percorsi applicativo e membership. |
| `PeerClusterTest.threeNodesDiscoverEachOtherThroughOneSeed` | La discovery attraversa un seed comune | Equivalente per composizione · `p2p_membership_gossip_shares_admission_and_expires_a_departure_once` e `p2p_membership_service_relays_a_detector_round_across_three_peers` osservano la propagazione a tre e `p2p_membership_services_admit_each_other_and_close_their_listeners` esercita il join dalla seed. |
| `PeerClusterTest.requestGetsTheHandlerReplyAndSendIsDelivered` | Il request/reply e il messaggio unidirezionale arrivano al destinatario | Portato · `requests_cross_owned_services_and_release_on_timeout_and_shutdown` verifica request/reply. `public_peer_messaging_delivers_and_releases_a_subscription` consegna il send con l’ID del mittente e i byte originali. Il probe TCP verifica le buste Java e Rust. |
| `PeerClusterTest.closedNodeIsReportedRemoved` | La chiusura del peer produce rimozione dal roster | Equivalente · `p2p_membership_services_admit_each_other_and_close_their_listeners` e `rust_seed_observes_java_graceful_departure_over_tcp`. |
| `PeerClusterTest.requestToUnreachableAddressFailsInsteadOfHanging` | Una richiesta a un destinatario irraggiungibile termina | Equivalente per composizione · la prova di request rust verifica timeout senza risposta e rifiuto immediato per destinatario ignoto. I probe di fallimento verificano la rimozione della destinazione non raggiungibile. |
| `PeerClusterTest.malformedInboundMessagesDoNotStopTheInboundPath` | Una connessione con frame incompleto non interrompe le richieste sane | Portato al servizio · `requests_cross_owned_services_and_release_on_timeout_and_shutdown` invia header e corpo troncati su connessioni locali, poi verifica una risposta applicativa. |
| `DefaultPeerTransportTest.completingRequestsAdmitsEveryPeerBeyondTheConcurrencyLimit` | Il completamento libera capacità per altre richieste oltre il numero di slot | Equivalente per il fan-out del poller operativo · `information_poll_drains_a_bounded_round_across_a_second_tick` tiene quattro richieste sospese alla volta, libera i posti tramite risposte e verifica tre gruppi di quattro peer distinti senza duplicati nel primo giro. |
| `DefaultPeerTransportTest.subscriptionBeforeFirstPollBindsEachPhysicalTopicOnlyOnce` | L’handler fisico non si registra due volte | Specifico del binding dinamico Java · Rust costruisce il registro delle route del servizio all’avvio. Le prove del responder passano dal registro iniziale. |
| `DefaultPeerTransportTest.closeAndResubscribeRemoveTheExactPhysicalHandler` | Rimuovere e ricollegare un destinatario sullo stesso topic interrompe le consegne al destinatario precedente | Portato al contratto offload · `v2_auction_receipts_cross_the_owned_p2p_services` ritira l’inbox, verifica il rifiuto su TCP e pubblica il successore sullo stesso topic. Il successore riceve mittente e payload e risponde, mentre il canale vecchio, ancora osservabile, resta vuoto. `v2_scheduled_packets_use_the_selected_peer_application_channel` verifica anche che un invio trattenuto dall’owner schedulato ritirato non riappaia nel successore. Il responder Rust tiene la route fissa e cambia il destinatario con una sola pubblicazione. |
| `DefaultPeerTransportTest.onlyCurrentActiveExplicitAnnouncementsAreEligible` | Solo la membership attiva e l’annuncio esplicito corrente rendono un endpoint eleggibile | Equivalente · `endpoint_roster_requires_current_membership_and_expires_at_fifteen_seconds` e `runtime_roster_accepts_announced_endpoints_and_removes_departed_peers`. |
| `DefaultPeerTransportTest.closedOrOldIncarnationSubscriptionsNeverDeliver` | Le consegne vecchie vengono bloccate dopo cambio di incarnazione o arresto | Equivalente per composizione · `p2p_isolation_does_not_deliver_frames_from_an_old_connection`, `only_a_current_member_and_its_correlation_complete_the_request` e la prova locale di chiusura del client. |
| `DefaultPeerTransportTest.oversizedPayloadAndConcurrentRequestsAreBounded` | Dimensione e quantità di richieste applicative rispettano limiti espliciti | Equivalente ai limiti Rust · `outbound_envelope_bounds_text_and_bytes`, `framing_rejects_truncation_and_oversize` e `caller_cancellation_keeps_the_budget_until_the_physical_send_releases_it`. |
| `DefaultPeerTransportTest.limitsOutstandingRequestsAndReleasesPermitOnCancellation` | Una richiesta cancellata rilascia il posto appena non possiede più I/O in corso | Equivalente al confine fisico · `caller_cancellation_keeps_the_budget_until_the_physical_send_releases_it` e il round trip locale con timeout osservano rilascio e riutilizzo. |
| `DefaultPeerTransportTest.stopDropsRetainedWireHandlers` | La fine del servizio rende indisponibili client e callback precedenti | Equivalente per composizione · `requests_cross_owned_services_and_release_on_timeout_and_shutdown` osserva BrokenPipe e `p2p_transport_receives_complete_frames_and_closes_its_connections` chiude i reader. |
| `DefaultPeerTransportTest.localEndpointUsesCurrentTransportIncarnationAndDisappearsOnStop` | L’endpoint segue l’incarnazione corrente e sparisce quando la sessione non è attiva | Equivalente · `p2p_application_session_is_absent_outside_active_and_renews_on_rejoin` e il test di chiusura dell’owner del trasporto. |
| `DefaultPeerTransportTest.excludedAnnouncedEndpointCannotSendOrReceiveOperationalRequests` | L’esclusione ritira un endpoint annunciato sia in ingresso sia in uscita | Portato · `operational_requests_recheck_selection_in_both_directions` usa due servizi con endpoint annunciati. Un solo PUT esclude il peer nel roster locale; la richiesta in uscita è rifiutata, quella in ingresso scade e nessun handler viene chiamato. Il ping di controllo risponde e AUTO ripristina le richieste dopo il nuovo annuncio. |
| `PeerMessagingTest.sendGoesToTheAddressOfAnActivePeer` | Un invio applicativo risolve un peer attivo all’indirizzo corrente | Portato · `public_peer_messaging_delivers_and_releases_a_subscription` invia tramite la membership e verifica la consegna al sottoscrittore attivo. |
| `PeerMessagingTest.sendToInactiveOrUnknownPeerFailsExplicitly` | Un peer ineleggibile non riceve traffico applicativo | Portato · `broadcast_uses_current_selection_when_first_polled` rifiuta il send verso un peer escluso. `one_way_client_reports_unknown_peers_and_an_empty_broadcast` verifica `NotFound` per il peer ignoto. |
| `PeerMessagingTest.broadcastReachesOnlyActivePeers` | Il broadcast applicativo sceglie solo i peer attivi | Portato · `broadcast_uses_current_selection_when_first_polled` verifica il conteggio e i destinatari con un peer escluso e dopo la sua riammissione. `broadcast_counts_a_failed_write_while_send_returns_its_error` verifica il conteggio in presenza di un errore di trasporto. |
| `PeerMessagingTest.incomingFromActivePeerIsDeliveredWithItsId` | L’handler riceve l’identità confermata e può rispondere | Equivalente al responder · `requests_cross_owned_services_and_release_on_timeout_and_shutdown` e `only_a_current_member_and_its_correlation_complete_the_request` verificano consegna e correlazione. |
| `PeerMessagingTest.incomingFromInactiveOrUnknownSenderIsDropped` | Un sender ineleggibile non raggiunge l’handler | Portato al confine dei messaggi schedulati · `v2_scheduled_packets_use_the_selected_peer_application_channel` invia su loopback lo stesso pacchetto da un peer prima ammesso e poi escluso dal predicato. La richiesta esclusa scade e l’inbox resta vuota. La prova del roster verifica anche il rifiuto del predicato per un’identità sconosciuta. |
| `PeerMessagingTest.reservedTopicPrefixIsRejected` | Il client pubblico Java non può usare il prefisso riservato ai messaggi di controllo | Portato al confine pubblico · `public_peer_messaging_delivers_and_releases_a_subscription` rifiuta i topic riservati e le sottoscrizioni duplicate. |
| `PeerMessagingTest.broadcastTargetsAreChosenWhenSubscribedNotWhenBuilt` | Il roster di un broadcast è quello valido al momento dell’esecuzione | Portato · `broadcast_uses_current_selection_when_first_polled` costruisce la future prima dell’esclusione e la avvia dopo. Il peer escluso non riceve il messaggio. |
| `PeerMessagingTest.exclusionIsRecheckedWhenAnOperationalRequestIsSubscribed` | Un’esclusione successiva alla costruzione della richiesta blocca l’invio | Portato · `operational_requests_recheck_selection_in_both_directions` costruisce la future prima del PUT e la esegue dopo. `p2p_queued_request_releases_its_permit_if_selection_changes` esercita anche l’esclusione avvenuta con il comando già in coda, prima che l’owner lo trasformi in un invio. |
