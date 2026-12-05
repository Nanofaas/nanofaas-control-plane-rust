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

La prova Unix `docker_one_shot_installs_the_plan_before_opening_admission`
negozia un’epoca V2 e passa le assegnazioni all’attuatore collegato al
catalogo, con Docker Engine e runtime simulati in locale. Dimostra che
il router accetta il piano anche fuori dalle etichette UTC e che alla
scadenza monotona il router e le ammissioni fisiche e logiche si chiudono.
Una lease già in corso mantiene il conteggio fino al rilascio.

Questo percorso è compilato nei test. Restano aperti il collegamento
alle API e il passaggio tra epoche. In Java la tolleranza di mezzo
periodo riguarda l’instradamento del piano precedente e termina quando
l’attivazione successiva lo ritira.
