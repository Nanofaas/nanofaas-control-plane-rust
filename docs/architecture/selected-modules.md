# Comporre e verificare i moduli Rust

Ogni directory in [platform/modules](../../platform/modules) contiene un crate.
Il nome della directory è l’ID ufficiale usato nelle ricette. Per esempio,
[async-queue](../../platform/modules/async-queue) possiede la strategia
`src/strategy.rs`, il comando `cli/command.rs`, il contratto `api/mod.rs`,
il frammento OpenAPI e le prove di ordine, saturazione e accodamento HTTP.

| Percorso | Responsabilità |
| --- | --- |
| `api/mod.rs` | Contratti disponibili anche senza feature. Per async-queue e forecasting-wasm l’API aggiuntiva è vuota. |
| `src/lib.rs` e `src/` | Esportazione del contratto e logica del server con feature `server`. |
| `cli/mod.rs` e `cli/` | Estensione con feature `cli`. Con `cli=false` esportare `pub const COMMANDS: &[&str] = &[];`. |
| `tests/api.rs`, `tests/server.rs`, `tests/cli.rs` | Ogni profilo deve eseguire almeno un test del proprio target. Aggiungere qui anche fixture e test di integrazione specifici. |
| `module.properties` | Identità, dipendenze, conflitti, partecipazione della CLI e compatibilità per i moduli esterni. |
| `Cargo.toml`, `Cargo.lock` | Versione esatta e risoluzione riproducibile del singolo modulo. |

Le sette estensioni attive sono async-queue, sync-queue, runtime-config,
build-metadata, forecasting, p2p-discovery e offload. La diagnostica di
sync-queue arricchisce `invoke`. I tre provider, autoscaler, concurrency-control
e forecasting-wasm hanno un’estensione senza comandi.

Il [core](../../platform/core) separa contratti, servizi, runtime di esecuzione
e scheduler. Le code condividono il motore e il worker dello scheduler.
Il control plane mantiene catalogo, HTTP, capacità, stato e avvio. Il codice
che usa tipi privati degli host, compresi alcuni adattatori server e CLI e i
relativi test, resta compilato dagli host tramite `#[path]`. I test dei soli
crate non coprono questi adattatori. Usare anche la verifica della ricetta.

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
gli altri moduli. La composizione crea manifesti temporanei con dipendenze
Cargo separate per il server e per la CLI. Il manifesto dell’artefatto registra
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
Cargo locali possono puntare solo al core e al protocollo del checkout.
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
