# Soglia di latenza P2P infinita

[Issue Java #334](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/334).
Il probe compila le classi originali per impostazioni, formato
su disco e persistenza dal commit `8a681ff4a83badd28f8350f68f227737e8cb5ce8`.
Riproduce il percorso con Jackson JSON e YAML 3.1.8 su file
temporaneo. Il server HTTP e il trasporto peer sono esclusi.
`NeighborSelector.Settings` è uno stub del contenitore dei valori.

Con Java e Python 3 nel PATH, usare un checkout Java che contiene
il commit. Passare come classpath una directory contenente
`jackson-core`, `jackson-databind` e `jackson-dataformat-yaml` 3.1.8,
`jackson-annotations` 2.21, `snakeyaml-engine` 3.1.1 e
`slf4j-api` 2.0.20. I JAR sono disponibili da Maven Central.

```sh
python3 tools/java-oracles/p2p-finite-latency/run.py "$JAVA_REPO" "/path/to/jars/*"
```

Con Temurin 25.0.5.1+2 la patch viene accettata. Al riavvio
il valore letto dallo YAML è una stringa, perciò Java scarta
l’intero gruppo e ripristina il valore base anche per il numero
di vicini.

```text
decoded={maxLatencyMs=Infinity, maxNeighbors=3}
accepted={maxLatencyMs=Infinity, maxNeighbors=3}
stored={maxLatencyMs=Infinity, maxNeighbors=3}
reloaded={}
```

Rust richiede una soglia finita e positiva prima di pubblicare
l’intera patch. I test verificano che un rifiuto lasci intatti
gli override già applicati.

```sh
cargo test --locked --offline -p nanofaas-control-plane --lib p2p_
```
