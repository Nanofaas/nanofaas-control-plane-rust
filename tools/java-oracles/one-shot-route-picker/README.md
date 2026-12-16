# Selezione del percorso one-shot

Il probe estrae `PlanRouter.WeightedPicker` senza modifiche dal commit
Java `8a681ff4a83badd28f8350f68f227737e8cb5ce8`. Confronta 17 estrazioni
con pesi nulli, normalizzazioni estreme e valori al confine tra due
percorsi. Il test Rust legge lo stesso file TSV.

Dal repository Rust, con JDK 25 e `JAVA_REPO` impostata sul checkout Java:

```sh
sh tools/java-oracles/one-shot-route-picker/run.sh \
  | diff -u tools/java-oracles/one-shot-route-picker/results.tsv -
cargo test --locked --no-default-features --features forecasting,runtime-config \
  -p nanofaas-control-plane --lib offload_
```

Per una richiesta originale il piano ordina i percorsi come in Java.
La scelta di un peer viene confermata contro l’incarnazione attiva.
Se il peer è scomparso, il percorso diventa cloud. Il fallback locale
continua a offrire il cloud quando la capacità locale non ammette la
richiesta. Le richieste già inoltrate non scelgono un secondo hop.
Un’assegnazione della stessa epoca deve corrispondere al peer e
all’incarnazione. Il lavoro ritardato da un peer ancora attivo passa
dall’ammissione locale corrente.

La prova a tre nodi usa il piano ottenuto da round e ACK Rust. Il
router è compilato nei test. Il chiamante dovrà collegare i metadati
HTTP, verificare la calibrazione del carico, ottenere i peer dal
trasporto e applicare le decisioni nel dispatch.
