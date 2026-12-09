# Offload one-shot, attivazione e routing

L’attuatore collega l’esito dell’asta alle repliche osservate dal provider.
Il provider possiede gli slot fisici e il loro drain. Il piano attivo
è uno snapshot pubblicato dal coordinatore. Il selettore applica i pesi
di quello snapshot alle nuove invocazioni.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `PlannedRoutingTest.rouletteUsesHalfOpenIntervalsAndNeverSelectsZeroWeight` | Gli estremi appartengono alla destinazione successiva e il peso zero non è selezionabile | Equivalente · `roulette_matches_java_at_boundaries_and_with_zero_weights` verifica i due estremi interni, il valore appena inferiore a uno e destinazioni con peso zero tramite il corpus Java. |
| `PlannedRoutingTest.invalidWeightsAndDrawsAreRejectedInsteadOfSilentlyRouting` | Il selettore rifiuta pesi non validi o privi di capacità complessiva e estrazioni fuori da [0,1) | Portato completando la prova precedente con le matrici Java per peso nullo, negativo, NaN e infinito e per estrazione negativa, unitaria, NaN e infinita. |
| `PlanActivationTest.immutablePlanHasHalfOpenWindowAndNoInventedCapacity` | Lo snapshot mantiene il proprio contenuto, scade all’estremo superiore e non assegna capacità locale assente | Portato · `three_nodes_negotiate_two_rounds_using_wire_batches` prepara il piano da un’asta finalizzata con zero repliche osservate. Il piano conserva lo snapshot dopo una modifica dell’osservazione, assegna zero al locale e tutto il forecast al cloud, e vale in `[start,end)`. |
| `PlanActivationTest.planCoversItsForecastRoundedToTheNearestQuantum` | Un piano può superare il forecast fino a mezzo quantum | Portato · `plan_accepts_nearest_quantum_rounding_and_rejects_excess_rate` esercita il validatore di un piano con forecast 0,24 e quantum 0,05. Accetta 0,25 e rifiuta 0,27 con errore di fattibilità. |
| `LogicalReadinessTest.sellerInstallsInboundBeforeAckAndLostReplyDoesNotInvalidateTheGrant` | Il seller mantiene l’inbound ricevuto anche quando il buyer perde la ricevuta e non conferma l’outbound | Portato al confine HTTP · `offload_ack_loss_and_recovery_are_published_by_the_activation_route` usa un’asta bilaterale e perde le ricevute dopo che il seller ha accettato il grant ridotto. La risposta di attivazione pubblica il grant parziale dopo il retry o mantiene il traffico residuo sul cloud quando tutte le risposte si perdono. Il replay restituisce lo stesso piano e le stesse diagnostiche senza inviare altri ACK. `v2_ready_ack_can_commit_the_seller_without_confirming_the_buyer` copre anche la perdita sul trasporto P2P locale. |
| `LogicalProviderTransitionTest.providerReadinessAndRemovalRespectThePhysicalPoolAcrossTransitions` | Una replica occupata impedisce di trasferire capacità fisica a un’altra funzione. Il rilascio consente il passaggio senza superare il tetto | Portato al confine del provider · `docker_one_shot_cannot_transfer_slots_until_dispatched_work_releases` attiva due repliche della prima funzione, conserva lo slot occupato quando il secondo epoch fallisce e trasferisce i due posti alla seconda funzione nel terzo epoch. Il log Engine verifica un massimo di due container avviati simultaneamente. |


## Budget di preparazione e drenaggio

Nel riproduttore del trasferimento fisico, l’attivazione del secondo
epoch fallisce dopo circa 20 secondi anche se il budget di preparazione
è di 2 secondi. Il catalogo avvia la riduzione prima della scadenza,
poi attende il timeout di drenaggio del provider Docker. Il piano
rimane ritirato e la funzione destinata a crescere resta a zero.
La prova usa Docker Engine simulato su socket Unix.

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue -p nanofaas-control-plane \
  --lib docker_one_shot_cannot_transfer_slots_until_dispatched_work_releases
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue -p nanofaas-control-plane \
  --lib offload_ack_loss_and_recovery_are_published_by_the_activation_route
```
