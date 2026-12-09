# Oracolo numerico Holt WASM

La fonte è NanoFaaS Java alla revisione
`723b29faa5a41e9880553944f253352cd9172441`.
Il probe ricostruisce i 100 casi di `HoltParityTest` con
`java.util.Random(42)` e chiama direttamente `TrendForecastSource.holt`.
Il TSV riporta dimensioni, primo tasso, pesi e tre valori nativi
per caso. Rust controlla direttamente questi campioni Java e confronta
l’intero vettore del guest con Holt nativo Rust.

Con JDK 25, eseguire dalla radice di un checkout della revisione
Java e impostare `probe_dir` al percorso assoluto di questa directory.
Il probe viene aggiunto come sorgente di test tramite uno script Gradle
di inizializzazione e genera il TSV nel file indicato.

```sh
./gradlew --offline --no-daemon -PjavaVersion=25 \
  -I "$probe_dir/oracle.init.gradle" \
  -DholtOracleSources="$probe_dir" \
  -DholtOracleOutput="$probe_dir/results.tsv" \
  :control-plane-modules:forecasting:test \
  --tests '*HoltSweepOracleExporterTest.exportsSamplesFromTheNativeJavaMatrix'
```
