# Comporre e verificare i moduli Rust

Per migrare i percorsi e ripetere i controlli sui binari, vedere
[Verifica dei confini del control plane](control-plane-verification.md).

Il [modello comune](component-model.md) distingue moduli funzionali, applicazioni,
librerie e strumenti. I quattro moduli obbligatori sono `core-services`,
`execution-runtime`, `metrics` e `http`. Come i tredici opzionali, hanno
`api/`, `cli/`, `src/` e `tests/`. Solo gli opzionali sono selezionabili.
Il launcher `clients/cli` compila il client HTTP, i comandi e i tipi
descritti nei rispettivi moduli. Le librerie hanno `api/`, `src/` e `tests/`.
Il diagnostico ha un manifest autonomo in `tools/containerd-probe`.
Il plugin Gradle usa direttamente `tools/xtask/Cargo.toml`.

Le rotte delle estensioni passano per
[`http/api/mod.rs`](../../platform/control-plane/core/http/api/mod.rs).
Il contratto associa metodi e percorsi agli handler forniti dal modulo.
La feature `http` si attiva sul server. L'applicazione fornisce i servizi
selezionati. Il modulo HTTP compone i router e il documento OpenAPI.
Le modifiche alle operazioni esistenti passano da `x-nanofaas-overlays`
nel frammento del modulo. Il controllo di architettura verifica le rotte
dichiarate e i test HTTP verificano la loro attivazione.

Ogni modulo selezionabile in [platform/modules](../../platform/modules) contiene un crate.
La directory `managed-deployment` raccoglie i tipi HTTP, le rotte, OpenAPI
e i comandi comuni ai provider. Si attiva solo tramite il provider selezionato.
Il nome della directory è l’ID ufficiale usato nelle ricette. Per esempio,
[async-queue](../../platform/modules/async-queue) possiede la strategia
`src/strategy.rs`, il comando `cli/command.rs`, il contratto `api/mod.rs`,
il frammento OpenAPI e le prove di ordine, saturazione e accodamento HTTP.

| Percorso | Responsabilità |
| --- | --- |
| `api/mod.rs` | Contratti disponibili anche senza feature. Per async-queue e forecasting-wasm l’API aggiuntiva è vuota. |
| `src/lib.rs` e `src/` | Esportazione del contratto e logica del server con feature `server`. |
| `cli/mod.rs` e `cli/` | Estensione con feature `cli`. Con `cli=false` la cartella contiene solo la documentazione della funzionalità. |
| `tests/api.rs`, `tests/server.rs`, `tests/cli.rs` | Ogni profilo previsto esegue almeno un test del proprio target. Il target CLI esiste solo con `cli=true`. Aggiungere qui anche fixture e test di integrazione specifici. |
| `module.properties` | Identità, dipendenze, conflitti, partecipazione della CLI e compatibilità per i moduli esterni. |
| `Cargo.toml`, `Cargo.lock` | Versione esatta e risoluzione riproducibile del singolo modulo. |

Le sette estensioni attive sono async-queue, sync-queue, runtime-config,
build-metadata, forecasting, p2p-discovery e offload. La diagnostica di
sync-queue arricchisce `invoke`. I tre provider, autoscaler, concurrency-control
e forecasting-wasm dichiarano `cli=false` e non entrano nel grafo della CLI.

Il [core](../../platform/control-plane/core) separa contratti, servizi e runtime di esecuzione.
Le code condividono il motore e il worker della [libreria scheduler](../../platform/libs/scheduler).
Le strategie esterne usano i contratti di core-api. La composizione aggiunge
il motore al server quando seleziona una coda.
Il [server](../../platform/control-plane/app) compone catalogo, HTTP, capacità,
stato e avvio. I collegamenti che usano tipi privati del server si trovano
in `src/adapters`. `src/adapters/scheduler` collega lo stato del server al
motore condiviso. La [CLI](../../clients/cli) compone separatamente le estensioni.
La verifica della ricetta include i test degli adattatori compilati dagli host
e quelli dei singoli moduli.

Forecasting, forecasting-wasm e concurrency-control condividono l’aggiornamento
di Holt dalla [libreria di calcolo](../../platform/libs/forecasting-math). Il contratto
pubblico del modulo forecasting espone `nanofaas_forecasting::api::HoltWeights`.
Le conversioni CPU in millicore e la configurazione dell’ambiente dei container
sono attivate dai provider tramite la feature `deployment` di execution-runtime.
La validazione del catalogo applica le regole del contratto HTTP nel server base.

### Scheduler e target di test

Il crate `nanofaas-scheduler` dipende da `nanofaas-core-api` e Tokio. Appartiene al workspace anche nel
profilo core. Entra nel grafo delle dipendenze del control plane solo
quando la ricetta seleziona almeno una coda. Con entrambe le code il
motore è unico e le strategie disponibili sono `per-function` e `shared-queue`.

| Proprietario | Target di test | Selezione |
| --- | --- | --- |
| `platform/libs/scheduler/tests` | `pending_work` e `pending_work_root_review` del crate | Indipendenti dalle code |
| `platform/libs/scheduler/tests/support` | `nanofaas-control-plane --lib` include motore, worker, switch e indici tramite `platform/control-plane/app/src/lib.rs` | Entrambe le code |
| `platform/libs/scheduler/tests/support/queued_attempt_model.rs` | `nanofaas-control-plane --lib` tramite `tests/support/invocation_review.rs` | `sync-queue`, anche da sola |
| `platform/libs/scheduler/tests/support/async_queue_root_review.rs` | `nanofaas-control-plane --lib` tramite `src/adapters/scheduler/queue.rs` | `cfg(queue_runtime)` con almeno una coda interna o esterna |
| `platform/modules/{async-queue,sync-queue}/tests` | Target `api`, `server` e `cli` con il manifest della singola coda | API senza feature, poi `server` e `cli` separatamente |
| Test HTTP dei moduli | `m3_async_queue`, `m3_sync_queue` e `runtime_config` del control plane | Una o entrambe le code e, per la configurazione, `runtime-config` |

Per riprodurre le verifiche di [runtime](../testing/java-test-port/runtime-scheduler.md#evidenza-locale-rust)
e [composizione HTTP](../testing/java-test-port/scheduler-http-composition.md#evidenza-locale-rust)
eseguire i tre comandi. Il primo verifica lo store, il secondo include il
worker dell’host e il terzo esegue i test HTTP con entrambe le code.

```sh
cargo test --locked --offline -p nanofaas-scheduler --test pending_work --test pending_work_root_review
cargo test --locked --offline -p nanofaas-control-plane --no-default-features --features async-queue,sync-queue --lib
cargo test --locked --offline -p nanofaas-control-plane --no-default-features --features async-queue,sync-queue,runtime-config --test runtime_config --test m3_async_queue --test m3_sync_queue -- --test-threads=1
```

`python3 scripts/test-recipe-isolation.py` verifica il grafo in copie prive
dei moduli omessi, incluso il caso di un descrittore malformato fuori dalla
selezione. `sh scripts/check_architecture.sh` controlla separatamente le
dipendenze e le regole del repository completo.

## Build locale e plugin

Usare un checkout pulito, la toolchain fissata dal repository e Python 3.11
o successivo. Su Linux il provider containerd richiede anche `protoc`.
Preparare la cache Cargo prima delle verifiche offline.

```sh
cargo fetch --locked
cargo run --locked -p xtask -- modules validate --modules async-queue
cargo run --locked -p xtask -- build --verify --profile dev --modules async-queue --output target/verified
cargo run --locked -p xtask -- build --verify --profile dev --preset core --output target/verified-core
```

Con il plugin Gradle della PR collegata, `validateRecipe` risolve i vincoli
e `assembleRecipe` richiede `build --verify`. Non occorre elencare o scaricare
gli altri moduli. Il workspace temporaneo collega i crate obbligatori e
proietta separatamente server e CLI. Ciascun host ha un manifesto privato e
collega i propri sorgenti e risorse al checkout. Il manifesto dell’artefatto registra
selezione richiesta ed effettiva, versioni, origini, revisioni e digest del
binario. Le prove e le esclusioni sono nei log di verifica.

## Moduli esterni

Il frammento proviene dalla [ricetta di prova](../../recipes/external-queue.yaml). I due pacchetti
in [tests/external](../../tests/external) mostrano il contratto completo.

```yaml
controlPlane:
  modules:
    - id: redis-queue
      path: ../tests/external/redis-queue
      package: nanofaas-redis-queue
      version: "0.1.0"
    - id: autoscaler
      path: ../tests/external/autoscaler
      package: nanofaas-external-autoscaler
      version: "0.1.0"
```

Per Git sostituire `path` con `git` e `rev` (SHA completo, 40 cifre esadecimali
minuscole), indicando `subdir` per un pacchetto in una sottodirectory.
Per un registry indicare `registry` e `package` e configurare le credenziali
in Cargo. Usare solo sorgenti fidate perché la build esegue codice e test.
I moduli ufficiali usano la versione del core. Un oggetto con sorgente esplicita
identifica un modulo esterno, anche se omonimo. La sua versione è esatta e
`schemaVersion=2` richiede un intervallo `requires.core`, per esempio
`>=0.1.0, <0.2.0`.

Le dipendenze ufficiali fanno riferimento agli ID ufficiali. Nei descrittori
esterni usare `id@origine` se il nome è ambiguo. `requires.strong` richiede
tutte le dipendenze, `requires.oneOf` almeno una e `requires.weak` consente
un’integrazione facoltativa. `conflicts` impedisce la composizione. Il
risolutore non aggiunge dipendenze implicite.

Creare un pacchetto autonomo senza campi ereditati dal workspace. I percorsi
Cargo locali possono puntare ai crate `core-api`, `core-services` ed
`execution-runtime` del core e a `platform/libs/protocol`. La composizione risolve
questi percorsi nello stesso workspace usato dagli host.
Pubblicare descrittore, sorgenti, test, dati e lockfile. Controllare il
contenuto con `cargo package --list` e ripetere i test sul pacchetto estratto.
La CLI attiva di un modulo esterno esporta `cli::COMMANDS` e
`cli::run(&[String]) -> i32`. L’estensione server generica esporta
`register() -> Result<(), String>`. Per ruoli specializzati vedere
`package.metadata.nanofaas.role` nelle due fixture. Una coda fornisce
`strategy::Index` e `strategy::STRATEGY`. L’autoscaler esterno richiede
esplicitamente una coda esterna selezionata e implementa `scale` e `apply`.

`python3 tests/external/verify.py` invia una richiesta HTTP a una FIFO
di prova e controlla le repliche richieste al destinatario simulato.
Non serve un server Redis. Le prove con infrastruttura reale restano in NanoLab.

## Copertura

La [matrice CI](../../.github/workflows/ci.yml) copre i 13 moduli con ricette
esplicite. `python3 scripts/test-recipe-isolation.py` crea checkout parziali e
introduce errori intenzionali. `sh scripts/check_architecture.sh` è il controllo
globale del repository. I suoi risultati distinguono violazioni, errori fatali
e riferimenti non verificati. Il plugin esegue i controlli circoscritti alla
ricetta. Il [censimento iniziale](../testing/module-migration-baseline.md)
documenta il confronto con Java prima della migrazione.

## Distribution verification

`assembleRecipe` and `build --verify` run the same checks against a single
resolved selection. Each queue distribution must pass tests in both
`pending_work` and `pending_work_root_review`. A successful Cargo exit with
no executed cases is insufficient. `assembleRecipeCli` runs API and CLI tests and the
CLI host suite. Neither operation accepts a dirty checkout or an occupied
destination. Verification logs include the revision, selected sources, target,
profile and digest of each product. Plain `build` remains a development path.

## Composed host source boundaries

Run `python3 scripts/check_selected_crates.py --selected async-queue sync-queue`
to check a composition. The source walk follows explicit module declarations,
`#[path]`, and literal or concatenated `include!` paths. It evaluates production
cfgs for the supported host profiles. It does not expand arbitrary macros or
generated code. Cargo and process tests check the compiled result separately.

Production compositions must use the selected module crate for both server
and CLI code. Any active host inclusion of module source fails the check,
including references to omitted modules. There are no migration exceptions.
Direct developer builds and test-only sources can still use explicit paths.
