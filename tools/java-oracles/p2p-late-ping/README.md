# Ping tardivo di un peer sostituito

Il probe estrae `LatencyMonitor.onPong` e `isUsable` dal commit Java
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` e li esegue con la tabella e il
selettore originali. Riproduce l’ordine dei callback senza avviare
ScaleCube o aspettare un timeout reale. Prima si rimuove un membro e
si registra lo stesso ID a un nuovo indirizzo. Poi si consegna la
risposta del vecchio indirizzo, oppure si esegue il suo callback di
timeout.

Java applica il campione alla nuova entry. Con una soglia di
25 ms, il vecchio pong da 5 ms la rende attiva senza una misura nuova.
Un timeout da 100 ms le attribuisce invece una latenza mai misurata.
[Issue Java #326](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/326)

Dal repository Rust, con JDK 25 e `JAVA_REPO` impostata sul checkout Java:

```sh
sh tools/java-oracles/p2p-late-ping/run.sh \
  | diff -u tools/java-oracles/p2p-late-ping/results.tsv -
cargo test --locked --no-default-features --features forecasting,runtime-config \
  -p nanofaas-control-plane --lib p2p_neighbors
```

La tabella Rust lega il ping all’identità locale della membership.
Una sostituzione o un riavvio della tabella invalida il campione prima
di cambiare latenza e coordinate. L’operazione restituisce l’esito in
modo che il chiamante aggiorni le proprie coordinate solo per
misurazioni accettate. Le prove coprono anche la mediana su nove
campioni, le due isteresi, la precedenza delle modalità API sulle
modalità operatore e l’invalidazione degli indirizzi attivi dopo una
riattivazione.

La tabella è ancora compilata nei test e lascia al chiamante il
budget di membership e la serializzazione degli eventi. La politica
di selezione è indipendente dal trasporto e dal formato di rete.
