# Richieste STATUS concorrenti in one-shot V2

[Issue Java #333](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/333).
Il probe compila `LogicalEpochInitiator`, `EpochTiming` e le interfacce
peer originali del commit `8a681ff4a83badd28f8350f68f227737e8cb5ce8`.
Usa impostazioni e trasporto simulati e non avvia né Docker né il
servizio applicativo.

Con Java e Python 3 nel PATH, usare un checkout Java che contiene
il commit. Il classpath della prova usa i seguenti artefatti Maven.

```sh
deps=$(mktemp -d)
curl -fsSLo "$deps/reactor-core.jar" https://repo.maven.apache.org/maven2/io/projectreactor/reactor-core/3.8.0/reactor-core-3.8.0.jar
curl -fsSLo "$deps/reactive-streams.jar" https://repo.maven.apache.org/maven2/org/reactivestreams/reactive-streams/1.0.4/reactive-streams-1.0.4.jar
curl -fsSLo "$deps/jackson-core.jar" https://repo.maven.apache.org/maven2/tools/jackson/core/jackson-core/3.1.8/jackson-core-3.1.8.jar
curl -fsSLo "$deps/jackson-databind.jar" https://repo.maven.apache.org/maven2/tools/jackson/core/jackson-databind/3.1.8/jackson-databind-3.1.8.jar
curl -fsSLo "$deps/jackson-annotations.jar" https://repo.maven.apache.org/maven2/com/fasterxml/jackson/core/jackson-annotations/2.21/jackson-annotations-2.21.jar
python3 tools/java-oracles/one-shot-status-overlap/run.py "$JAVA_REPO" "$deps/*"
```

Con Temurin 25.0.5.1+2 la prova ha prodotto questo risultato.

```text
statusRequests=2 activeBeforeDisarm=2 activeAfterDisarm=1
```

La sequenza accetta un salto d’epoca, attende il primo STATUS, accetta
un’epoca contigua e poi un secondo salto con il primo STATUS ancora sospeso.
Java perde il riferimento al primo abbonamento. Il port Rust tiene il
future nello slot di stato e lo rilascia quando l’epoca contigua lo
sostituisce o quando la sessione viene disarmata.
[Prove Rust](../../../docs/testing/one-shot-offload-actuation.md#pianificazione-v2)
