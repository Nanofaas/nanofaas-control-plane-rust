# Coordinatore dei round one-shot

Il coordinatore Java di riferimento è `EpochCoordinator` al commit
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. HELLO richiede una ricevuta
da ogni peer. OFFERS, BIDS, GRANTS e CHECK richiedono anche un batch
ricevuto da ciascun peer, compresi quelli senza messaggi. Il coordinatore
applica i batch in ordine Java per ID del peer e passa al round successivo
solo dopo CHECK. Lo stato dell’asta calcola il flag di cambiamento quando
pubblica repliche, prezzi o assegnazioni.

```sh
cargo test --locked --no-default-features --features forecasting,runtime-config \
  -p nanofaas-control-plane --lib offload_coordinator
```

La prova locale collega tre istanze Rust attraverso i byte serializzati,
sia V1 sia V2, includendo ritrasmissioni e ricevute di fasi sbagliate.
Ogni venditore assegna due unità, per quattro unità di flusso
provvisorie al compratore. Altri casi esercitano ricevute senza batch,
batch senza ricevute, la scadenza e il cambio della vista dei peer.
I test passano i byte direttamente al destinatario.

Il coordinatore appartiene ancora alla build di test. Il futuro driver di
rete deve correlare le risposte alle richieste, conservare gli stessi
byte per i retry, rispettare il parallelismo delle richieste e usare
la stessa sorgente monotona del solutore. Il lifecycle del modulo deve
scegliere l’epoca attiva o appena chiusa. Il canale READY/READY_ACK e
l’instradamento rimangono a carico dell’attuazione.
