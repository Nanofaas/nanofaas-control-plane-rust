# Scadenze dell’epoca logica one-shot

Dalla radice del repository, con `JAVA_REPO` impostata sul checkout Java e un JDK locale:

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
il router accetta il piano anche fuori dalle etichette UTC. Il margine
di rollover del piano pubblicato dura al più mezzo periodo ed è limitato
dal margine di drenaggio. READY scade invece al termine dell’epoca.
Alla fine del margine di instradamento non entrano nuove invocazioni.
Finché la proprietà delle repliche è valida, la nuova epoca riprende
gli stessi container. Una lease precedente mantiene lo slot fino al
rilascio e la pulizia tardiva della vecchia epoca lascia attivo il successore.

Questo percorso è compilato nei test. Il margine di drenaggio è
passato esplicitamente dall’orchestratore della prova. Restano aperti
il collegamento alla configurazione e alle API e la conduzione
automatica del cambio di epoca. Dopo la scadenza della proprietà
il catalogo Rust drena prima di trasferire il controllo, come
Java. [Prova di recupero](../../../docs/testing/one-shot-docker-epoch-resize.md)

## Scadenza anticipata di una preparazione V1

`LegacyAuctionDeadlineProbe.java` esegue il coordinatore Java originale con
un trasporto locale senza peer e due orologi pilotati. Con un budget di
500 ms e 40 ms ancora disponibili nel calendario UTC, l’asta Java
completa se gli input sono già pronti. Se il congelamento fa avanzare
entrambi gli orologi di 100 ms, la stessa asta Java termina con
`DEADLINE`. [Issue Java #353](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/353).

Dalla radice del port, impostare `JAVA_REPO` al checkout Java e
`JAVA_PROBE_DEPS` al percorso assoluto di una directory con Reactor Core 3.9.0,
Reactive Streams 1.0.4, Spring Context 7.1.0, Jackson Core e Databind
3.1.8 e Jackson Annotations 2.21. Eseguire il probe con JDK 25.

```bash
probe="$PWD/tools/java-oracles/one-shot-epoch-timing/LegacyAuctionDeadlineProbe.java"
classes=$(mktemp -d)
trap 'rm -rf -- "$classes"' EXIT
(
  cd "$JAVA_REPO" || exit 1
  mapfile -t sources < <(git ls-files \
    '*/src/main/java/*/oneshot/auction/*.java' \
    '*/src/main/java/*/oneshot/coordination/*.java' \
    '*/src/main/java/*/oneshot/solver/*.java' \
    '*/src/main/java/*/ForecastSnapshot.java' '*/src/main/java/*/ForecastQuery.java' \
    '*/src/main/java/*/PeerEndpoint.java' '*/src/main/java/*/PeerReceiver.java' \
    '*/src/main/java/*/PeerSubscription.java' '*/src/main/java/*/PeerTransport.java' \
    ':!**/AuctionRuntimeHints.java')
  javac -cp "$JAVA_PROBE_DEPS/*" -d "$classes" "${sources[@]}" "$probe" &&
    java -cp "$classes:$JAVA_PROBE_DEPS/*" LegacyAuctionDeadlineProbe
)
```

La prova Rust `v1_auction_keeps_the_time_remaining_after_freezing_inputs`
usa un orologio Tokio fermo. Verifica che il limite V1 cada a 140 ms
dall’avvio monotono, pari ai 100 ms già trascorsi più i 40 ms ancora
disponibili. Una prova separata mantiene il tetto di 500 ms dal primo
campione monotono.
