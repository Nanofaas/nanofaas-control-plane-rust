# Native forecasting trend models

The probe calls the original `TrendForecastSource` model and interval
calculation from NanoFaaS Java baseline
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. [Versioned results](results.tsv)

The vectors cover damped Holt, interval overlap, the last forecast step,
ARI with insufficient history, a fitted ramp and the amplitude cap.
The separate SOJOURN one-step fixture protects the shared Holt update.
[SOJOURN fixture](../load-forecast/README.md)

The [provider-selection fixture](selection.tsv) uses eight consecutive
10-second windows with rates 1, 2, 4, 3, 5, 6, 8 and 7. It projects the next
20 seconds with Java Holt and ARI. The EWMA reference applies alpha 0.5
to the same windows. The probe passes nanoseconds to the trend models’
interval mean, matching the units of the runtime query.

Run from the Rust checkout with JDK 25 on PATH and `JAVA_REPO` pointing to the Java checkout.
Set `JAVA_ORACLE_CLASSPATH` to SLF4J API 2.0.20.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "$JAVA_REPO" archive "$java_base" \
  platform/libs/forecasting-api/src/main/java \
  platform/modules/forecasting/src/main/java \
  | tar -xf - -C "$oracle_dir"
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/forecasting-native-models/ForecastModelsProbe.java \
  tools/java-oracles/forecasting-native-models/ForecastWindowsProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.forecasting.ForecastModelsProbe > "$oracle_dir/results.tsv"
diff -u tools/java-oracles/forecasting-native-models/results.tsv "$oracle_dir/results.tsv"
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.forecasting.ForecastModelsProbe selection > "$oracle_dir/selection.tsv"
diff -u tools/java-oracles/forecasting-native-models/selection.tsv "$oracle_dir/selection.tsv"
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.forecasting.ForecastWindowsProbe > "$oracle_dir/windows.tsv"
diff -u tools/java-oracles/forecasting-native-models/windows.tsv "$oracle_dir/windows.tsv"
cargo test --locked --no-default-features --features async-queue,concurrency-control \
  -p nanofaas-control-plane --lib forecast
```

The Rust model takes detached complete windows and has no access to the
clock, generation ownership or publication. It limits projection to
4,096 steps. The observation path runs in the router tests. The optional
forecasting build starts observations and exposes the Oracle trace admin
route when enabled. The one-shot offload consumer remains open. The optional WASM build uses the same windows and duration weighting.

The observation owner can reuse one set of complete-window counters for
EWMA and trend state. The Java baseline supplies the same accepted arrivals
and aligned windows to both sources. A generation change drops its old
state. The ingress boundary records external invoke and enqueue requests
after input validation and before service admission. Forwarded requests,
retries and callbacks do not contribute. A generation observed partway
through a window starts at the next full window. Capture a detached
history before calculating a trend so ARI does not hold the observation
lock. The Rust observation tests compare six state transitions with the
[Java EWMA trace](windows.tsv) and exercise an idle gap, detached trend
inputs and the function-count limit.

The router test also checks the immediate lifecycle snapshot, excludes
forwarded, malformed and unregistered traffic, and verifies that the
periodic refresh retires the removed function. It uses a fixed wall clock
and Tokio’s paused timer. The refresh uses the existing maintenance task
and releases the registry lock before accessing the observation store.
