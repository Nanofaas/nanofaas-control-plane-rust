# Forecast oracle snapshot

The probe calls the original Java store at `8a681ff4a83badd28f8350f68f227737e8cb5ce8`.
Its columns are case, status, revision, raw binary64 rate and age in nanoseconds.
It covers nanosecond weighting, intervals with gaps, observed zero, stale traces
and generation isolation. The one-shot offload module's
`ProfileEpochInputFactory` uses the selected forecast for each function
generation and epoch. The oracle is one of the selectable sources for that
product path. The probe runs with JDK 25 and the sibling Java checkout.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C ../nanofaas archive "$java_base" \
  platform/libs/forecasting-api/src/main/java \
  platform/modules/forecasting/src/main/java \
  | tar -xf - -C "$oracle_dir"
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/forecasting-oracle/OracleStoreProbe.java
java -cp "$oracle_dir/classes" OracleStoreProbe > "$oracle_dir/results.tsv"
diff -u tools/java-oracles/forecasting-oracle/results.tsv "$oracle_dir/results.tsv"
```
