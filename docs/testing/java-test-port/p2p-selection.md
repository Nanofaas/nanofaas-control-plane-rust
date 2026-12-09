# P2P discovery, selezione dei peer e misure

La tabella possiede la finestra RTT e la decisione per peer. Il nodo
applica il risultato soltanto se il ticket appartiene alla membership
corrente. Il codec convalida i 32 byte della misura. Vivaldi aggiorna
insieme coordinate ed errore. Il servizio di informazioni remote
possiede il timer e le richieste in corso. Le prove del nodo non
stabiliscono da sole il comportamento del timer o del trasporto.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `NeighborSelectorTest.noThresholdNoMaxMeansEveryoneActiveEvenUnmeasured` | Senza limiti anche peer non misurati sono selezionabili | Portato al selettore · `zero_auto_slots_keep_forced_peers_only` verifica due peer senza misure. |
| `NeighborSelectorTest.excludedIsNeverActive` | L’esclusione prevale su ogni evidenza di latenza | Equivalente · `modes_hints_and_max_neighbors_follow_java_precedence` verifica la precedenza di EXCLUDED anche su FORCE_ACTIVE e la riapertura dello slot. |
| `NeighborSelectorTest.forcedIgnoresThresholdAndMax` | Un peer forzato consuma uno slot e ignora soglia e tetto | Equivalente per composizione · `modes_hints_and_max_neighbors_follow_java_precedence` verifica consumo e override. `zero_auto_slots_keep_forced_peers_only` verifica anche un RTT alto e un tetto zero. |
| `NeighborSelectorTest.thresholdSetCutsSlowAndUnmeasuredPeers` | I peer veloci, lenti e senza misure hanno esiti distinti | Equivalente · `modes_hints_and_max_neighbors_follow_java_precedence` verifica Selected, Latency e NoMeasurement nello stesso insieme. |
| `NeighborSelectorTest.restoredRttNeverSatisfiesTheThreshold` | Una stima ricaricata ordina i peer ma non vale come misura per la soglia | Equivalente · la prova di precedenza ripristina una stima sotto soglia e osserva NoMeasurement. |
| `NeighborSelectorTest.maxNeighborsKeepsLowestRttUnmeasuredLastRestoredHintOrders` | L’ordine usa RTT, stima salvata e assenza di misura | Portato · `neighbor_rank_orders_hints_and_breaks_ties_by_id` seleziona RTT 10 e stima 20 prima del RTT 30 e del peer senza misura. |
| `NeighborSelectorTest.maxNeighborsZeroActivatesOnlyForced` | Il tetto zero conserva solo i peer forzati | Portato · `zero_auto_slots_keep_forced_peers_only` verifica direttamente le due decisioni. |
| `NeighborSelectorTest.hysteresisKeepsActivePeerJustAboveThreshold` | Il peer già attivo beneficia della tolleranza del dieci per cento | Portato · `threshold_hysteresis_and_rank_margin_have_distinct_boundaries` accetta il peer attivo all’estremo e rifiuta il peer inattivo con la stessa misura. |
| `NeighborSelectorTest.activePeerFarAboveThresholdIsDropped` | Anche il peer già attivo viene escluso quando supera la tolleranza | Equivalente · `window_threshold_and_rank_hysteresis_are_independent` espelle un peer passato a 25 ms con limite 20. La nuova prova aggiunge l’estremo immediatamente successivo. |
| `NeighborSelectorTest.tieBreaksById` | A parità di rango decide l’ID, anche in ordine di input inverso | Portato · `neighbor_rank_orders_hints_and_breaks_ties_by_id` verifica lo spareggio ASCII e quello secondo l’ordinamento UTF-16 Java. |
| `NeighborSelectorTest.anActiveNeighborKeepsItsSlotAgainstAnAlmostEqualChallenger` | Il margine assoluto evita un rimpiazzo causato da una piccola differenza | Portato · `threshold_hysteresis_and_rank_margin_have_distinct_boundaries` usa uno sfidante che vincerebbe col solo margine percentuale. |
| `NeighborSelectorTest.aClearlyBetterChallengerStillTakesTheSlot` | Un vantaggio superiore all’isteresi sostituisce il peer attivo | Portato · la prova del margine verifica la sostituzione con 30 e 10 ms. |
| `RttWindowTest.emptyHasNoMedian` | Una finestra vuota non espone RTT | Portato al confine della finestra · `rtt_window_uses_even_and_odd_medians_and_evicts_the_oldest_sample`. |
| `RttWindowTest.medianOfOddAndEven` | La mediana usa il valore centrale o la media dei due centrali | Portato · la stessa prova verifica entrambi dopo inserimenti non ordinati. |
| `RttWindowTest.oldestSampleIsEvicted` | La finestra piena espelle per ordine di arrivo | Portato · il decimo campione sposta la mediana da 50 a 40. L’inserimento successivo porta la mediana a 50. I due passaggi distinguono l’espulsione FIFO dall’espulsione del minimo o del massimo. |
| `VivaldiTest.twoNodesConvergeToTheMeasuredRtt` | Due coordinate inizialmente coincidenti convergono entro 3 ms da RTT 50 ms | Portato · `p2p_vivaldi_two_nodes_converge_from_the_same_origin` usa una direzione iniziale deterministica. |
| `VivaldiTest.triangleEmbedsAllThreeDistances` | Tre nodi approssimano tutte le tre distanze | Equivalente · `p2p_vivaldi_converges_to_three_measured_distances` usa la stessa matrice, lo stesso numero di iterazioni e la stessa tolleranza. |
| `VivaldiTest.coincidentNodesAreSeparatedNotNaN` | Nodi coincidenti ottengono una distanza finita positiva | Equivalente · `p2p_vivaldi_drops_bad_updates_and_separates_coincident_nodes` osserva il risultato finito dopo la scelta della direzione. |
| `VivaldiTest.nonPositiveRttIsIgnored` | Zero e RTT negativi non aggiornano lo stato | Portato per lo zero · la prova esistente verifica anche valori negativi e non finiti. |
| `VivaldiTest.coordRoundTripsThroughAList` | La rappresentazione persistita conserva le coordinate; una lista mancante o corta produce l’origine | Portato per il fallback · `p2p_vivaldi_restores_the_java_defaults` e la fixture YAML coprono rappresentazione e ripristino. |
| `VivaldiTest.nonFiniteCoordinatesFromAListOrAFileBecomeTheOrigin` | Coordinate non finite non contaminano la posizione | Portato · `p2p_vivaldi_restores_the_java_defaults` verifica direttamente NaN e infinito sui tre assi e il ripristino con errore non finito. |
| `VivaldiTest.anUpdateThatWouldOverflowIsDiscarded` | Una distanza che eccede il range numerico lascia immutati coordinate ed errore | Equivalente · `p2p_vivaldi_drops_bad_updates_and_separates_coincident_nodes` prova valori finiti molto grandi. |
| `LatencyMonitorTest.pingRecordsRttAndActivatesAFastPeer` | Un pong valido registra RTT e può attivare il peer | Equivalente al nodo e alla proiezione · `a_valid_ping_activates_a_measured_neighbor_under_the_configured_threshold`. |
| `LatencyMonitorTest.slowPeerStaysOutUnderTheThreshold` | Una misura sopra soglia non attiva il peer | Equivalente al selettore · la prova di precedenza verifica un peer lento misurato e uno veloce nello stesso roster. |
| `LatencyMonitorTest.failedPingIsSwallowedAndCountsAsASampleAtTheTimeout` | Un timeout effettivo alimenta la finestra col valore configurato | Portato dal socket al roster amministrativo · `live_ping_timeout_updates_the_admin_roster_and_the_next_pong_recovers` accerta che il PING arrivi a un peer su loopback. Prima della scadenza RTT è null. Dopo il silenzio, il roster espone 1.000 ms e l’esclusione per latenza, mentre membership e coordinate restano intatte. Un pong successivo riattiva il peer. `p2p_node_timeout_changes_rtt_only_and_cannot_cross_isolation` copre anche il fence al nodo. |
| `LatencyMonitorTest.pingHandlerRepliesWithLocalCoordinateAndError` | Il payload emesso contiene coordinate ed errore locali in 32 byte | Equivalente al codec · `p2p_latency_matches_the_java_big_endian_payload` confronta tutti i byte e la prova del nodo verifica che rappresentino la coordinata corrente. |
| `LatencyMonitorTest.malformedPongIsIgnored` | Un pong malformato non modifica la misura o la coordinata | Equivalente · `p2p_node_discards_stale_and_malformed_pongs_before_updating` osserva sia RTT sia coordinate. |
| `LatencyMonitorTest.pongWithNonFiniteValuesDoesNotPoisonTheCoordinates` | Il nodo respinge un pong non finito senza registrare RTT | Portato al nodo · la prova precedente inietta un payload NaN di 32 byte assieme al controllo positivo. |
| `LatencyMonitorTest.theScheduleSurvivesARoundSlowerThanItsInterval` | Quando un round supera il periodo, un round futuro parte ancora | Portato · `latency_poll_starts_new_rounds_after_a_peer_outlasts_the_interval` osserva quattro giri sul canale delle richieste applicative. Con intervallo di 50 ms, il peer lento resta in attesa fino al timeout di 300 ms. Il peer veloce riceve un nuovo ping solo nel giro successivo. |
| `LatencyMonitorTest.repeatedTimeoutsAgeThePeerOutOfTheThresholdInsteadOfFreezingItsLastRtt` | Le misure vecchie vengono sostituite dai timeout e il peer esce dal roster attivo | Portato al nodo · `p2p_node_repeated_timeouts_replace_a_fast_median_without_moving_coordinates` verifica il passaggio dal quarto al quinto timeout nella finestra di nove, a coordinate immutate. |
| `LatencyMonitorTest.hugeFiniteCoordinatesDoNotTurnOurOwnIntoNaN` | Coordinate finite fuori range fanno scartare tutto il campione | Portato al nodo · `p2p_node_discards_stale_and_malformed_pongs_before_updating` verifica la stessa coppia di invarianti con un payload di 32 byte e coordinate dell’ordine di 10³⁰⁰. |

La proposta DeepSeek ha aiutato a selezionare spareggio, espulsione FIFO
e degenerazione delle coordinate. Il selettore usa i soli criteri del
contratto attuale. La finestra Rust conserva valori in ordine d’arrivo
senza timestamp per singolo campione, e usa una mediana in virgola mobile.

## Tabella del roster

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `PeerTableTest.newPeerIsActiveWhenNoRulesApply` | Un peer nuovo è attivo se la policy non impone requisiti | Equivalente · `availability_fences_measurements_and_peer_requests` osserva subito un indirizzo attivo senza RTT. |
| `PeerTableTest.thresholdActivatesPeerOnlyAfterAFastMeasurement` | Un peer senza RTT resta inattivo fino alla prima misura ammessa | Equivalente · `a_valid_ping_activates_a_measured_neighbor_under_the_configured_threshold`. |
| `PeerTableTest.apiModeBeatsOperatorModeAndClearingFallsBack` | L’override API prevale e il reset ripristina la modalità dell’operatore | Equivalente · `modes_hints_and_max_neighbors_follow_java_precedence` e la prova a processo di reset verificano entrambi gli ordini. |
| `PeerTableTest.modeSetBeforeThePeerIsDiscoveredApplies` | Un override impostato prima della discovery si applica al primo inserimento | Equivalente · `api_modes_grow_independently_of_peer_capacity` inserisce un peer già marcato EXCLUDED. |
| `PeerTableTest.rejoinWithNewAddressFollowsTheId` | Lo stesso ID assume il nuovo indirizzo e la riga precedente scompare | Portato al roster · `active_address_tracks_policy_replacement_and_removal` verifica il nuovo indirizzo e l’assenza di riferimenti al vecchio nello snapshot. Il roster Rust è indicizzato per ID. |
| `PeerTableTest.removedPeerDisappears` | La rimozione elimina la riga e il relativo indirizzo attivo | Portato · la stessa prova verifica tabella vuota e lookup negativo alla rimozione dell’ultimo peer. |
| `PeerTableTest.restoredHintOrdersButNeverPassesTheThreshold` | Una stima ricaricata non attiva un peer soggetto a soglia | Equivalente · `modes_hints_and_max_neighbors_follow_java_precedence` conserva la stima sotto soglia ma osserva NoMeasurement. |
| `PeerTableTest.recomputeAppliesSettingsChanges` | Una nuova policy cambia la selezione delle righe esistenti | Portato · `active_address_tracks_policy_replacement_and_removal` applica il limite di un vicino a un roster di due e seleziona il più veloce. |
| `PeerTableTest.activeAddressOfAnswersInOneStepAndOnlyForActivePeers` | Il lookup atomico restituisce l’indirizzo solo per il peer attivo | Portato · la stessa prova verifica il peer attivo, quello conosciuto ma inattivo e quello assente. |
