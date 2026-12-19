# Riepilogo dell’upload forecast con due scrittori

Il test forza l’interleaving delle chiamate `replace` e `summary` del
controller usando la classe Java originale `OracleForecastStore`. La
prima scrittura installa la revisione 1. La seconda installa la 2 prima
che la prima legga il riepilogo. La prima lettura restituisce la 2 e
la sua data di produzione. La prova esercita lo store e il confine fra
le due chiamate del controller. [Issue Java #352](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/352).

Dal checkout Rust, usare il JDK 25 e un checkout Java a
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`.

```bash
java_repo=/path/to/nanofaas-java
work=$(mktemp -d "${TMPDIR:-/tmp}/nanofaas-forecast-summary.XXXXXX")
trap 'rm -rf "$work"' EXIT
oracle=tools/java-oracles/forecast-summary-race/OracleSummaryInterleaving.java
api="$java_repo/platform/libs/forecasting-api/src/main/java"
store="$java_repo/platform/modules/forecasting/src/main/java/it/unimib/datai/nanofaas/modules/forecasting/OracleForecastStore.java"
mapfile -d '' -t api_sources < <(find "$api" -type f -name '*.java' -print0)
"$JAVA_HOME/bin/javac" -d "$work" "${api_sources[@]}" "$store" "$oracle"
"$JAVA_HOME/bin/java" -cp "$work" OracleSummaryInterleaving
```
