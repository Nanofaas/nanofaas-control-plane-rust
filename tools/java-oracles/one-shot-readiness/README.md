# Conferme di disponibilità one-shot

Il probe estrae senza modifiche `ReplicaPlanActuator.receiveBatch` dal
commit Java `8a681ff4a83badd28f8350f68f227737e8cb5ce8`. Compila il metodo
con `AuctionCodec` e `Assignment` originali. Il contesto minimo del probe
fornisce un peer attivo, la generazione corrente, una finestra aperta e
una singola assegnazione provvisoria di quattro unità. Ogni batch passa
dal codec prima di raggiungere il ricevitore.

Java accetta due conferme discordanti nello stesso batch e registra
l’ultima. Mettendo le stesse conferme in batch separati, rifiuta la seconda.
Il risultato dipendente dall’ordine è riportato nell’[issue Java #325](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/325).

Con `JAVA_REPO` impostata sul checkout Java, JDK 25 e classpath con Jackson core e
databind 3.1.8 e annotations 2.21:

```sh
sh tools/java-oracles/one-shot-readiness/run.sh "$JACKSON_CLASSPATH" \
  | diff -u tools/java-oracles/one-shot-readiness/results.tsv -
```

Rust valida tutte le conferme contro l’assegnazione originale e contro
le quantità già viste nello stesso batch. Un conflitto rifiuta tutto il
batch prima di registrare valori o la chiusura del peer. Una ripetizione
identica è idempotente. Il venditore registra l’impegno all’arrivo del
READY_ACK. Il compratore registra il proprio impegno quando il venditore
accetta proprio il READY_ACK spedito.

```sh
cargo test --locked --no-default-features --features forecasting,runtime-config \
  -p nanofaas-control-plane --lib offload_
```

La prova a tre nodi consegna le assegnazioni provvisorie dal coordinatore
dell’asta al proprietario delle conferme. Il venditore comunica una
quantità osservata dopo che il chiamante ha predisposto la capacità.
Il test usa quantità sintetiche e consegna i messaggi come byte,
sia in V1 sia in V2. Il trasporto, il controller delle repliche fisiche,
la verifica della generazione al momento della pubblicazione e il
routing applicativo rimangono a carico dell’integrazione.
