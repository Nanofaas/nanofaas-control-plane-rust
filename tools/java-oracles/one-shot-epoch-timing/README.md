# Scadenze dell’epoca logica one-shot

Dalla radice del repository, con il checkout Java affiancato e un JDK locale:

```sh
sh tools/java-oracles/one-shot-epoch-timing/run.sh | diff -u tools/java-oracles/one-shot-epoch-timing/results.tsv -
cargo test --locked --offline -p nanofaas-control-plane --lib offload_coordinator::
```

Le righe riportano budget in secondi, scadenza dell’asta, attivazione e
scadenza dell’epoca in nanosecondi. Il clock Java parte da 3 s, il ritardo
di attivazione è 2 s e le etichette UTC, nel passato, distano 5 s e 1 ns.
Il test Rust confronta le proprie scadenze con entrambe le righe. Verifica
anche il rifiuto di un budget zero e di un intervallo fuori scala.

Nel test a tre nodi, V2 usa una sola origine monotona per arrestare
l’asta e rifiutare i riscontri READY alla scadenza dell’epoca. V1 usa
le scadenze fornite dal chiamante. Il solutore conserva i propri limiti
di lavoro e memoria.

Il controllo esercita il coordinatore compilato nei test. Il collegamento
alle API, all’attivazione del provider e al ciclo di vita del piano è ancora
in corso. In Java la tolleranza di mezzo periodo riguarda l’instradamento
del piano precedente e termina quando l’attivazione successiva lo ritira.
