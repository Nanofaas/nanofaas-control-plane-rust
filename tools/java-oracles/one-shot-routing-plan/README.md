# Piano di instradamento one-shot

Il probe compila `ActiveRoutingPlan` e `Assignment` dal commit Java
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. Verifica la fattibilità e
gli intervalli del piano Java per sei casi. I tre valori accettati
vengono confrontati nel test Rust a tre nodi. Il calcolo della capacità
del venditore segue `ReplicaPlanActuator.installLocalReadiness` e
assegna prima i flussi in ingresso in ordine di ID.

Dal repository Rust, con JDK 25 e `JAVA_REPO` impostata sul checkout Java:

```sh
sh tools/java-oracles/one-shot-routing-plan/run.sh \
  | diff -u tools/java-oracles/one-shot-routing-plan/results.tsv -
cargo test --locked --no-default-features --features forecasting,runtime-config \
  -p nanofaas-control-plane --lib offload_
```

La prova Rust riduce da due a una le repliche disponibili del primo
venditore. Le osservazioni sono sintetiche e includono la generazione
attesa. Il venditore offre la quantità effettiva solo dopo che il
chiamante può installare la propria vista locale. Con una previsione di
7,2 richieste/s, il compratore ne assegna due in locale e 5,2 al cloud
prima delle conferme. Dopo l’ACK del venditore, tre richieste/s passano
ai peer e 2,2 restano al cloud. Il piano conserva la previsione prima
dell’arrotondamento per il solutore. Alla pubblicazione viene ricontrollata
la generazione della funzione.

Il test genera un piano e scambia byte tra tre coordinatori in memoria.
Il driver di rete, l’osservazione delle repliche dal provider e la
selezione del percorso su invocazioni reali restano da integrare.
