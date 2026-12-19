# Cleanup dei temporanei P2P

[Issue Java #335](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/335).
Il probe compila `P2pStateFile`, il modello e la modalità del peer
originali da `8a681ff4a83badd28f8350f68f227737e8cb5ce8` e invoca
il cleanup chiamato all’avvio. Il file di un altro nodo e il
temporaneo dell’operatore vengono eliminati perché condividono
il prefisso con il percorso corrente.

Con Java e Python 3 nel PATH usare il classpath descritto
[nella prova della soglia P2P](../p2p-finite-latency/README.md).

```sh
python3 tools/java-oracles/p2p-state-temp-cleanup/run.py "$JAVA_REPO" "/path/to/jars/*"
```

Con Temurin 25.0.5.1+2.

```text
own=false other=false operator=false
```

Rust legge il solo percorso di stato configurato. La scrittura
atomica rimuove il temporaneo di cui è proprietaria se fallisce
prima del rename. Il test locale verifica che i nomi degli altri
temporanei restino intatti e che un errore dopo il rename abbia
un esito distinto.

Il layout YAML e la fixture di round trip derivano dalla proposta DeepSeek
(`SHA-256 2e9df7f2209cdf7fcd42ba030edf670278c24e7f96c087d770391078b49886b2`).
La revisione ha corretto il tipo di errore della serializzazione e la
gestione dei documenti `null`, coperta da un test dedicato. Il formato e
la persistenza sono compilati nei test in attesa del servizio P2P.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features --lib p2p_
cargo test --locked --offline -p nanofaas-control-plane --no-default-features --lib catalog
```
