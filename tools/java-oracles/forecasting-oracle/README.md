# Forecast oracle snapshot

The probe calls the original Java store at `8a681ff4a83badd28f8350f68f227737e8cb5ce8`.
Its columns are case, status, revision, raw binary64 rate and age in nanoseconds.
It covers nanosecond weighting, intervals with gaps, observed zero, stale traces
and generation isolation. The one-shot offload module's
`ProfileEpochInputFactory` uses the selected forecast for each function
generation and epoch. The oracle is one of the selectable sources for that
product path. The probe runs with JDK 25 and `JAVA_REPO` pointing to the Java checkout.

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
javac -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/forecasting-oracle/OracleStoreProbe.java
java -cp "$oracle_dir/classes" OracleStoreProbe > "$oracle_dir/results.tsv"
diff -u tools/java-oracles/forecasting-oracle/results.tsv "$oracle_dir/results.tsv"
cargo test --locked --no-default-features --features async-queue -p nanofaas-control-plane --lib forecast_oracle
```

The Rust test uses the same queries and compares the serialized fixture
byte for byte. Additional tests cover competing writers, invalid replacements
and the 100,000-entry limit. DeepSeek contributed the initial store. Independent
review repaired two shadowed test helpers and simplified the row index to one
sorted vector per function. Lookups borrow their keys and skip earlier rows
using binary search.

The HTTP test exercises the Rust control-plane router. Trace timestamps use
the RFC 3339 strings declared in OpenAPI and used by the Java one-shot
integration test. Jackson's extra numeric epoch and expanded-year
representations are outside that documented request shape. The adapter uses
the already locked Jiff package without a timezone database. Jiff enters the production graph only when a consumer of it is selected.
The forecasting profile uses it without pulling in the Kubernetes client.

The following command verifies the feature with the actual control-plane
binary on loopback. It checks startup validation, OpenAPI and trace uploads.

```sh
cargo test --locked --no-default-features --features forecasting -p nanofaas-control-plane --test forecasting_profile
```
