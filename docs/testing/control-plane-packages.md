# Verifica dei package del control plane

## Distribuzione dei sorgenti del 12 dicembre 2026

Rispetto a `47a578d`, 37 file hanno cambiato directory. Alla radice di
`crates/control-plane/src` rimangono `lib.rs` e `main.rs`. Il confronto dei
sorgenti, normalizzati i percorsi relativi, conferma che i corpi dei moduli
spostati sono invariati. Il confronto dei riferimenti interni risolti da
archunit restituisce le stesse 3.519 occorrenze per origine, destinazione e tipo.
La misura esclude i riferimenti irrisolti e non prova l'equivalenza a runtime.

Eseguire `sh scripts/check_architecture.sh` per verificare la
[mappa dei proprietari](../architecture/source-rules.md#source-ownership),
le dipendenze e le rotte HTTP anche nelle sottodirectory.

## Verifiche precedenti

Il refactoring è stato collaudato su Linux x86-64, con Java 25 tramite il wrapper Gradle e Rust 1.100.1 con il lockfile del progetto. DeepSeek è stato usato su incarichi circoscritti tramite Claude Code con `--effort xhigh`. La revisione dei diff e le verifiche di accettazione sono state eseguite localmente.

| Confine | Java, dopo `728e5100` | Rust, dopo `c3b49a2` | Verifica del contratto |
| --- | --- | --- | --- |
| Input di invocazione | `930d8819` | `6eae47f` | Token JSON grezzi, forma e precedenza dei rifiuti, lifecycle della quota. |
| Codec del catalogo | `2c0cb803`, `71f37a75` | `5be6a56` | Schema e limiti, recupero, ordinamento, errore prima del commit e commit incerto. L’I/O atomico resta nello store. |
| Wire P2P | `4d66918f` | `19af236` | Framing e codec ScaleCube 2.7.12. Protocollo applicativo, socket, task, membership e consegna restano ai rispettivi proprietari. |
| Cache dei corpi di risposta | Solo Rust | `05e6c99` | `AppState` possiede la cache. Codifica singola per chiave, viste separate e rilascio dopo l’ultimo clone. |

La baseline Rust porta già Holt e la dipendenza `concurrency-control → forecasting` in un commit separato. Il confronto Java `723b29fa..728e5100` include correzioni di comportamento per membership P2P, provisioning Kubernetes e offload. Il porting qui riguarda i confini dei package verificati. I diff delle due serie lasciano invariati gli SDK.

## Prove locali

- Java. Test mirati di deserializzazione, invocazione, persistenza e P2P, ArchUnit con le composizioni `none` e `all`, SpotBugs sul control plane e su `p2p-discovery`. Le fixture negative hanno prodotto gli errori attesi. `processAot` e `compileAotJava` sono passati con i moduli disattivati. L’esecuzione di una native image Java è fuori dalla verifica effettuata.
- Rust. `cargo fmt --all -- --check` e `cargo test --locked --workspace --no-fail-fast` superati con 1.983 test eseguiti e 31 ignorati, come nella suite sulla baseline. Matrice Linux con i comandi e i target di [CI](../../.github/workflows/ci.yml) superata con 1.757 test Docker, 400 Kubernetes e 59 containerd (2 integrazioni native ignorate). Le prove di offload ordinario hanno eseguito separatamente i 6 casi di `offload_eager_process` contro un binario compilato con `offload`. `python3 tools/java-oracles/verify_test_port_inventory.py` ha verificato 2.676 coppie uniche sorgente e metodo.
- Catalogo. Il test `loads_and_rewrites_a_known_java_schema_one_snapshot_byte_for_byte` in [`catalog.rs`](../../platform/control-plane/core/core-services/src/catalog/catalog.rs) confronta il campione Java storico. I casi invalidi restano nel corpus di test del catalogo.
- Interoperabilità. `cargo test --locked -p nanofaas-scalecube-wire` ha eseguito 22 prove. Le 11 prove di processo P2P Rust sono passate. I [probe Java–Rust](../../tools/java-oracles/p2p-membership/README.md) hanno eseguito 7 casi di membership e 1 request/reply per ciascuna revisione Java, `8a681ff4a83badd28f8350f68f227737e8cb5ce8` e `4d66918f`. Entrambe producono la [cattura wire](../../tools/java-oracles/p2p-cluster-envelope/wire.tsv) byte per byte (`eed558b72f95a05eee49c1c01ba13981d7ac4a201886b50600ff6672d545f6b6`). I checksum delle fixture della nuova crate sono verificati da `python3 scripts/check_architecture_dependencies.py --self-test`.

## Controlli architetturali

`sh scripts/check_architecture.sh` ha superato 2.117 profili Cargo e 10 regole sorgente sia sulla baseline sia sul candidato. Le fixture intenzionali del candidato comprendono 14 prove delle dipendenze e 20 delle regole sorgente. I profili risolvono dipendenze normali e di build per il target Linux. `cargo tree --locked -p nanofaas-control-plane --no-default-features --edges normal,build` conferma anche lo stesso insieme di package e versioni nel core prima e dopo. Il grafo core esclude ScaleCube e Kubernetes, e la fixture inversa verifica che ScaleCube non possa dipendere dal control plane. Il codice `cfg(test)` del core esercita la stessa crate tramite una dev-dependency.

Le [regole sorgente](../architecture/source-rules.md) analizzano percorsi, import e riferimenti risolvibili nei file selezionati. Accorpano i rami `cfg` inline, inclusi i test inline. Le directory di test esterne, i corpi ed espansioni di macro, il codice generato e i riferimenti irrisolti sono fuori da questa garanzia. La baseline segnala 11.681 riferimenti irrisolti e il candidato 11.657. A supporto dei confini interni, i test mirati e la revisione hanno verificato ownership, lock e durata dei corpi in cache.

## Misure edge

Baseline `c3b49a2` e candidato `bdfe01c`, entrambi da checkout puliti e usando `cargo build --locked --release -p nanofaas-control-plane --no-default-features --bin nanofaas-control-plane`. Per P2P aggiungere `--features p2p-discovery`. Dimensioni da `stat` e picco RSS da `VmHWM` in `/proc/<pid>/status`. Tre avvii per combinazione, in memoria su loopback, attesa di `/actuator/health` e poi dieci richieste di salute. Con P2P è abilitato anche il nodo locale. Per gli avvii usare `--experimental-in-memory`, indirizzi distinti di loopback per `--listen` e `--management-listen` e, per P2P, aggiungere `--nanofaas.p2p.enabled=true --nanofaas.p2p.external-host=127.0.0.1`. Il campione descrive l’avvio a riposo.

| Composizione | Byte prima | Byte dopo | Picco RSS mediano prima | Picco RSS mediano dopo |
| --- | ---: | ---: | ---: | ---: |
| Core | 7.632.664 | 7.637.288 | 5.256 KiB | 5.104 KiB |
| P2P | 10.980.040 | 11.013.576 | 6.460 KiB | 6.516 KiB |

L’OpenAPI effettivamente servita da `/openapi.yaml` coincide byte per byte prima e dopo (49.076 byte nel core, 70.724 con P2P). I manifest release confermano composizione core vuota e solo `p2p-discovery` nel profilo P2P. Tra baseline e candidato differiscono i campi di provenienza del commit, del lockfile e del binario. Per ripetere i manifest di distribuzione, eseguire `cargo run --locked -p xtask -- build --preset core --profile release --output <directory>` e poi il corrispondente `build --modules p2p-discovery --profile release --output <directory>`. Usare un target Cargo separato per ogni checkout e confrontare `sourceCommit`, `requestedModules` ed `effectiveModules` negli `artifact-manifest.json`.

## Allineamento dei contratti dei moduli con Java

Rust parte da `1bb8dba00e983098c92908396b6f0cb4392c669f`.
Il riferimento strutturale Java è `2ecd0e8ae298569347a18b292f0db3a0d473e7f0`
con il plugin Gradle `0.1.5`. Il riferimento per l'interoperabilità warm
sarà quello della [issue Java #371](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/371).

### Composizione

`tests/composition/source.json` registra percorso upstream e SHA-256 per
ognuno dei 13 descrittori copiati byte per byte con `git show`. I tre provider
mantengono gli ID precedenti dopo lo spostamento delle directory Java.
Le chiavi del file identificano le copie originali. I descrittori operativi
sono ora [nei moduli](cli-recipes.md#proprietà-dei-moduli). La verifica SHA-256
esclude la riga finale `cli` specifica di Rust.

`forecasting` è predefinito. `offload` dichiara `forecasting` e
`p2p-discovery` come requisiti deboli. `sync-queue` dichiara `runtime-config`
come requisito debole. Il requisito forte `concurrency-control → forecasting`
ora coincide con Java. Le selezioni esplicite di xtask richiedono un elenco
completo, mentre Cargo espande le feature e il build script verifica il set
effettivo. Il preset Rust `core` è vuoto.

`./gradlew -q :control-plane:printSelectedControlPlaneModules` sulla revisione
Java e `cargo run --locked -p xtask -- modules validate --preset java-default`
risolvono gli stessi nove ID: async-queue, autoscaler, build-metadata,
concurrency-control, forecasting, k8s-deployment-provider, offload,
runtime-config e sync-queue. `cargo test --locked --offline -p xtask` passa su
macOS ARM64. I manifest degli altri oracoli continuano a identificare le
revisioni da cui derivano le loro fixture.

### Primo modulo

Il controllo dei sorgenti riconosce le directory registrate e verifica
gli import tra API e implementazioni. La fixture di architettura verifica
anche tre archi vietati, compreso il re-export dell'implementazione.

`build_metadata::api::BuildMetadata` espone i dati. Il produttore conserva
la risoluzione una tantum. La prova HTTP confronta il JSON servito con
la serializzazione della vista Rust, mantenendo i campi nullabili.
La suite build-metadata e i 19 test OpenAPI mirati sono passati con
`--features build-metadata,runtime-config` su macOS ARM64.


### Verifiche dell'incremento strutturale

- Il checker dei sorgenti ha superato le 22 fixture in `source_rules` e la scansione del repository.
  Rileva le dichiarazioni `#[path] mod` che attraversano un confine e riconosce i backend
  dalle directory anche quando un file viene rinominato. Il controllo Cargo passa sui
  2.117 profili del target `aarch64-apple-darwin`.
- I cinque target `build_metadata`, `m3_async_queue`, `m3_sync_queue`,
  `m3_queue_metrics` e `m3_concurrency_control` hanno superato 57 casi con le
  feature `build-metadata,runtime-config,async-queue,sync-queue,concurrency-control`.
  Passano anche le prove mirate dell'endpoint P2P e dell'inventario Kubernetes
  su API simulata.
- Con Gradle 0.1.5 e il build script Cargo ho confrontato i documenti OpenAPI
  generati per core, java-default, Kubernetes e Docker. I quattro documenti
  Rust coincidono byte per byte con Rust `1bb8dba`. I profili a provider singolo
  dichiarano le stesse operazioni nei due port. Nel core Java documenta due
  operazioni sulle repliche (10 contro 8) e nel profilo java-default documenta
  dieci operazioni amministrative one-shot aggiuntive (27 contro 17). Rimangono
  anche differenze negli schemi e nei metadati delle operazioni comuni.
- Linux ARM64 con Rust 1.100.1, come utente non root, al checkpoint `3362f0a`.
  La suite workspace ha passato 1.984 test con 31 ignorati. Il profilo Docker
  con P2P, forecasting WASM e offload ha passato 1.704 test con 16 ignorati.
  Il filtro containerd ha passato 59 test con 2 integrazioni ignorate.
  Queste prove usano le fixture dei provider e non richiedono daemon reali.
- Ripetuti i due profili Linux dopo l'estrazione delle viste core e lo spostamento
  di autoscaler e runtime-config. Lo snapshot `2481cd7` conferma 1.704 test
  Docker e 59 containerd, con gli stessi test ignorati.
- Sulla revisione Java `2ecd0e8ae`, `assembleRecipe -Precipe=recipes/local-demo.yaml`
  ha creato le immagini locali del control plane e delle funzioni word-stats
  Java Lite e Python. La conversione e la validazione Rust selezionano
  `async-queue,container-deployment-provider`.
- Con la coda sincrona o asincrona selezionata da sola hanno superato 52 casi
  i target delle code e del controller di concorrenza. I test P2P sono stati
  ripetuti dopo l'introduzione delle viste di catalogo e capacità nell'API del core.
- La configurazione client dei provider e la gestione delle lease sono esercitate
  con le fixture del repository. L'inventario Java mantiene le sue 2.676 coppie
  sorgente/metodo e le revisioni storiche da cui derivano.
- L'estrazione del lifecycle ha passato su Linux ARM64 42 test mirati per
  Kubernetes, 1.704 test per il profilo Docker (16 ignorati) e 59 test per
  containerd (2 integrazioni ignorate). Il profilo core compila con
  `--no-default-features`. Le suite dei provider usano fixture locali.
- La suite workspace del candidato ha passato 1.984 test con 31 ignorati.
  `scripts/check_architecture.sh` ha verificato 2.117 composizioni Cargo sul
  target macOS ARM64 e le 11 regole sui riferimenti riconosciuti nel sorgente.

### Confronto breve del core

Rust 1.100.1 su Linux ARM64, preset `core`, profilo Cargo `release`, stesso
ambiente per le due revisioni. Ogni eseguibile ha completato una prova e un
ciclo da 20 richieste a 10 richieste/s, senza errori o rifiuti. Il picco RSS
è il massimo osservato tra prova e ciclo. I tempi indicano quando tutti e
cinque i contatori di risorse sono tornati a zero, con TTL di 30 secondi.

| Revisione | Eseguibile (byte) | Picco RSS (MiB) | Svuotamento prova / ciclo (s) |
| --- | ---: | ---: | ---: |
| Baseline `1bb8dba00e98` | 8.105.032 | 4,61 | 30,064 / 30,020 |
| Candidato `3fb9dda1a01a` | 8.105.632 | 4,61 | 30,071 / 29,998 |

I sette scenari `check_core_workload_local.py` hanno prodotto gli stessi
contatori. Il caso retry ha completato la richiesta dopo due chiamate
upstream su entrambe le revisioni. La prova breve misura un carico locale
EXTERNAL con upstream loopback e non copre la saturazione.

- SHA-256 eseguibile baseline `7394b6381f8d398aa59b53822c4156aa02331135159051d238f80faae9e9cd59`.
- SHA-256 eseguibile candidato `f4b6e6057c85e3072bdbae65b17d06affe944a6a0a1fedd430cd8ded41c4b6d8`.

Per riprodurre la misura, eseguire i comandi da ciascuna revisione con una directory di output distinta.

```sh
CARGO_NET_OFFLINE=true cargo run --locked --offline -p xtask -- build \
  --preset core --profile release --output artifacts/core-checkpoint
python3 scripts/check_core_workload_local.py \
  --binary artifacts/core-checkpoint/nanofaas-control-plane --composition core
python3 scripts/measure_local.py --smoke \
  --binary artifacts/core-checkpoint/nanofaas-control-plane \
  --manifest artifacts/core-checkpoint/artifact-manifest.json \
  --output artifacts/core-checkpoint-smoke
```

### Contratto di lifecycle

Il coordinatore usa il contratto condiviso per registrazione, aggiornamento,
scala, rimozione e ripristino di Kubernetes e Docker. L'invocazione usa la
stessa API di prenotazione delle repliche per tutti e tre i provider.
Containerd ha un contratto che preserva le scritture intermedie di intenti
e tentativi. Le operazioni native di avvio, scala e rimozione appartengono al
provider. Il catalogo serializza le mutazioni e salva ogni checkpoint prima
che il provider pubblichi le repliche o ritiri gli oggetti corrispondenti.
Al riavvio il provider verifica le identità sull'intero catalogo prima di
interagire con containerd. Il core salva le sostituzioni pianificate prima
dell'avvio, poi salva le repliche pronte prima di aprire l'ammissione. Le prove
simulano anche errori di scrittura in entrambi i punti. Le utilità dei tre
backend sono riunite nella cartella della famiglia deployment.

### Layout dei moduli opzionali

Forecasting, WASM, concurrency-control, offload e P2P hanno le implementazioni
nelle rispettive cartelle. La finestra di previsione espone una vista in sola
lettura a offload e conserva la selezione del modello per la singola query.
Offload dichiara le rotte P2P attraverso `ApplicationRoute` e `PeerSelection`.
La gestione delle richieste, i limiti e i timeout restano nel servizio P2P.
Il controllo sorgente esercita sia l'import dell'API sia il rifiuto di un
accesso diretto all'implementazione della membership.

La coda asincrona continua a usare il motore comune. Le superfici riservate
per async-queue e forecasting-WASM rimangono nella mappa dei contratti.

### Confronto finale della composizione e dell'OpenAPI

Java `2ecd0e8ae298569347a18b292f0db3a0d473e7f0` con plugin Gradle `0.1.5`
e il candidato Rust selezionano gli stessi moduli per i cinque profili.
L'OpenAPI Rust, generata su Linux ARM64, è identica byte per byte alla
baseline Rust `1bb8dba00e983098c92908396b6f0cb4392c669f` in tutti e cinque i
profili. I tre profili con un singolo provider espongono le stesse operazioni
in Java e Rust. Il confronto YAML mostra anche differenze preesistenti nelle
definizioni delle operazioni comuni e negli schemi condivisi.

| Profilo | Operazioni Java | Operazioni Rust | Operazioni presenti solo in Java |
| --- | ---: | ---: | --- |
| Core | 10 | 8 | Lettura e modifica del numero di repliche |
| `java-default` | 27 | 17 | Dieci operazioni amministrative one-shot |
| Kubernetes | 10 | 10 | Nessuna |
| Docker | 10 | 10 | Nessuna |
| Containerd | 10 | 10 | Nessuna |

Per riprodurre le selezioni, usare `:control-plane:printSelectedControlPlaneModules`
in Java e `cargo run --locked -p xtask -- modules validate` in Rust. Per i
singoli provider selezionare un ID esplicito, per `java-default` usare i
preset e per il core selezionare `none` in Java e `--preset core` in Rust.
La generazione usa `:control-plane:composeControlPlaneOpenApi` e il file
`openapi-composed.yaml` prodotto dal build script Cargo. La compilazione
Rust di containerd richiede Linux.

### Confini tra core e moduli

Il core legge le decisioni e conserva lo stato di concorrenza per generazione
tramite l'API del modulo. L'implementazione applica gli stessi calcoli e usa
gli stessi campioni e limiti. Capacity controlla ancora la generazione
attiva prima di applicare la decisione o il grant condiviso.

Il router usa l'API di offload per validare i metadati degli hop e selezionare
la destinazione ordinaria. Forecasting costruisce il router Oracle usando il
proprio store. Runtime-config invia a forecasting il valore di selezione
validato tramite l'API del modulo.

Tutti e tre i provider espongono la lettura delle repliche tramite il
contratto di osservazione. Il core conserva i controlli sulla generazione
previsti per ciascun backend. Per containerd il catalogo ricontrolla il commit
e il provider conferma che le identità osservate siano ancora quelle ammesse. Il server avvia P2P e offload. Offload
riceve soltanto il client applicativo e le viste dei peer, mentre il server
chiude P2P se l'avvio di offload fallisce. La prova di avvio parziale verifica
che la porta P2P sia di nuovo disponibile.

### Lavoro residuo

Restano i collegamenti espliciti di avvio e integrazione elencati dal
controllo sorgente. La [verifica warm](warm-http-completion.md) fissa la
revisione Java che integra #371 e riporta le prove separate del watchdog
one-shot e delle immagini legacy.
