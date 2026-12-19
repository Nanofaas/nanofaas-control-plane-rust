# Replay dell’attivazione dopo il rilascio one-shot

[Java #332](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/332) è riprodotto
sul commit `8a681ff4a83badd28f8350f68f227737e8cb5ce8`. Lo script estrae
`LogicalPreparation`, `activate` e i due metodi `drainAndRelease`
dai sorgenti Java originali. La fixture usa Reactor e sostituisce
orologio, creazione iniziale del piano, registrazione delle metriche
e rilascio fisico. HTTP e Docker non partecipano alla prova.

Con Java e Python 3 nel PATH, scaricare gli artefatti Maven pubblici
e passare la directory del checkout Java con il commit disponibile.

```sh
deps=$(mktemp -d)
curl -fsSLo "$deps/reactor-core.jar" https://repo.maven.apache.org/maven2/io/projectreactor/reactor-core/3.8.0/reactor-core-3.8.0.jar
curl -fsSLo "$deps/reactive-streams.jar" https://repo.maven.apache.org/maven2/org/reactivestreams/reactive-streams/1.0.4/reactive-streams-1.0.4.jar
python3 tools/java-oracles/one-shot-drain-activation/run.py "$JAVA_REPO" "$deps/reactor-core.jar" "$deps/reactive-streams.jar"
```

Con Temurin 25.0.5.1+2 la prova ha prodotto questo risultato.

```text
first=PREPARED {function=1} release=true active=null remainingLeases=0 replay=PREPARED {function=1} physicalActivations=1
```

Rust invalida il risultato HTTP e le ricevute dell’asta quando inizia
il ritiro, conservando il vincolo di monotonicità delle epoche.
[Prove Rust](../../../docs/testing/one-shot-offload-actuation.md#rilascio-amministrativo)
