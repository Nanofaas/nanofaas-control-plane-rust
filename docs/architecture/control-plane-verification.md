# Verifica dei confini del control plane Rust

Confronto con `bc07206` su macOS arm64, Rust 1.100.1. Le ricette CLI ed
`external-queue` usano il profilo dev. I server core, forecasting-wasm e
p2p-discovery usano il profilo release.
Per la struttura delle estensioni vedere [Moduli selezionati](selected-modules.md).

## Migrazione

* Il server si trova in `platform/control-plane/app`. I collegamenti con i moduli sono in `src/adapters`. La decisione di ritentare e la pubblicazione sulla coda sono distinte in `core/execution-runtime/src/invocation`. Un callback può completare il tentativo prima della pubblicazione.
* I crate obbligatori sono sotto `platform/control-plane/core`. `core-api` espone generazioni e `TimerSnapshot`. Il runtime continua a riesportare lo snapshot. Una CLI amministrativa può leggere le metriche senza compilare il runtime di esecuzione.
* Le code condividono il motore `platform/libs/scheduler`. Il server senza code esegue i retry diretti senza dipenderne. Gli algoritmi di previsione condivisi sono in `platform/libs/forecasting-math` (`nanofaas-forecasting-math`). I moduli esterni possono usare solo i percorsi pubblici ammessi dal compositore.
* Chi incorpora il server deve aggiornare i percorsi a Cargo, ai sorgenti e alle fixture. I comandi per nome di package e gli ID delle ricette rimangono validi.

## Risultati locali

| Verifica | Esito |
| --- | --- |
| Test diretti, confronto per identificatore | I 21 casi scheduler e i casi retry dei quattro profili di partenza sono conservati. I profili finali core, async, sync e misto eseguono 28, 36, 39 e 45 test retry. |
| Selezione | Verificate 45 suite API, server e CLI applicabili nei moduli ufficiali e nelle due fixture esterne. Verificati i lockfile anche dai manifest dei singoli moduli. |
| Composizione | Il modulo escluso danneggiato lascia intatto il risultato. Sono respinti suite selezionate vuote, sorgenti selezionate mancanti e dipendenze esterne non ammesse. |
| Artefatti | Hash SHA-256 dei tre eseguibili CLI e dei server core, forecasting-wasm, p2p-discovery ed external-queue uguali ai rispettivi manifest. Le prime cinque ricette sono state controllate a `6c8ade3`, le ultime due a `77ce142`. |
| Architettura | 2.117 profili Cargo controllati. Nessuna violazione statica rilevata. Il controllo lascia 16.056 riferimenti irrisolti. La copertura è parziale e va integrata con compilazione e prove di isolamento. |
| Interoperabilità | I due round trip CLI normalmente ignorati sono stati eseguiti. Le CLI Java e Rust hanno elencato le funzioni registrate su ciascun server core. |
| Workspace | 955 test superati. Dei tre ignorati, due sono i round trip CLI. Il terzo richiede il test TLS locale. |
| TLS | I cinque casi del probe sono passati su Linux arm64 con Rust 1.100.1 in un container isolato. Sul Mac il certificato temporaneo genera `UnknownIssuer` nel caso trusted. La verifica non modifica i certificati del sistema. |

La prova HTTP usa due funzioni EXTERNAL, senza code. L'endpoint di test risponde
429 con `Retry-After: 1`. Per la prima funzione restituisce 200 al secondo
tentativo. Per la seconda esaurisce due retry. Entrambi i server restituiscono
501 su enqueue, producono sequenze `X-Dispatch-Attempt` pari a 1–2 e 1–2–3,
restituiscono `EXTERNAL_ERROR` con 429 e conservano l'header. Il contatore
`function_retry_total` vale rispettivamente 1 e 2. Confrontare i nomi degli
header senza distinzione di maiuscole e i campioni Prometheus come numeri.

## Riproduzione

Usare un checkout pulito e lasciare gli output sotto `target`. Si possono confrontare
due raccolte di casi con `python3 scripts/compare_recipe_cases.py compare BASE.json HEAD.json`.
Per una verifica diretta di ogni modulo selezionato usare anche le istruzioni nella
[guida](selected-modules.md).

```sh
set -eu
cargo fetch --locked
cargo fetch --locked --manifest-path tools/architecture/Cargo.toml
cargo test --locked --workspace --no-fail-fast -- --test-threads=1
cargo test --locked -p xtask
cargo test --locked -p nanofaas-scheduler
cargo build --locked -p nanofaas-control-plane --no-default-features
cargo test --locked -p nanofaas-cli --test cli_contract real_ -- --ignored --test-threads=1
cargo test --locked -p nanofaas-control-plane --no-default-features --lib retry
for feature in async-queue sync-queue async-queue,sync-queue; do
  cargo test --locked -p nanofaas-control-plane --no-default-features --features "$feature" --lib retry
done
python3 scripts/test-recipe-isolation.py
sh scripts/check_architecture.sh
for name in cli-core cli-admin cli-offload core external-queue forecasting-wasm p2p-discovery; do
  case "$name" in
    cli-*) action=cli; binary=nanofaas ;;
    *) action=assemble; binary=nanofaas-control-plane ;;
  esac
  output="target/verify-$name"
  cargo run --locked -p xtask -- recipe "$action" --recipe "recipes/$name.yaml" --output "$output"
  test "$(shasum -a 256 "$output/$binary" | cut -d' ' -f1)" = "$(jq -er .binarySha256 "$output/artifact-manifest.json")"
done
```

Per eseguire il probe separato su Linux seguire le istruzioni della
[prova TLS](../testing/http-pool-tls-progress.md). Il file di certificati
temporaneo vale solo per il processo di test.

La matrice Linux di [CI](../../.github/workflows/ci.yml) esegue i profili dei
provider singoli e misti. Su tag e avvio manuale le righe miste assemblano anche le ricette
`containerd`, `docker-one-shot` e `kubernetes-autoscaler` e controllano gli hash.
I test di recovery portabili e l'assembly non dimostrano l'esecuzione di un
carico con un demone containerd reale o un cluster Kubernetes.
