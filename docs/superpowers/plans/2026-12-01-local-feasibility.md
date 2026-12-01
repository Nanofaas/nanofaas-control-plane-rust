# Local feasibility implementation plan

> **For agentic workers:** eseguire un task per volta secondo `superpowers:executing-plans`. Metodo scelto dall'utente: DeepSeek tramite Claude Code implementa; Codex supervisiona, rivede e verifica. Non sostituire DeepSeek con un altro implementatore senza motivazione esplicita.

**Goal:** ottenere la prima slice locale misurabile e i dati con cui scegliere budget realistici; non dichiarare completa la parità del core.

**Architecture:** workspace piccolo, server indipendente dalla CLI, protocollo condiviso solo dove serve. Composizione opzionale e limiti espliciti dall'inizio; nessun SDK modificato.

**Tech Stack:** Rust, Cargo, Tokio/Axum/Serde da fissare nella toolchain; Python standard library per il primo harness locale. Nessun framework di benchmark aggiuntivo finché il semplice harness basta.

**Spec:** [Design del porting](../specs/2026-12-01-rust-port-design.md).

**Stato:** esecuzione autorizzata nella delega confermata dall'utente. Task 1 completato; registry/bootstrap e superficie HTTP del task 2 verificati. Task 3 verificato con integrazione locale completa; lifecycle/capacità del task 2 verificati; composizione verificata; restano le misure. Codex procede tra i task senza chiedere approvazioni di routine.

## Global constraints

- Gli SDK non vanno modificati. Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; verifiche esclusivamente locali, senza VM.
- DeepSeek usa esplicitamente `--effort xhigh`. Codex accetta ogni consegna solo dopo lettura e verifica.
- 20/30/64 MiB sono riferimenti esplorativi, non gate. Limiti di risorse, correttezza e assenza di crescita illimitata restano obbligatori.
- Nessun provider compilato per default; build-metadata è opzionale, non un motivo per includere tutti i moduli.
- Nessuna pubblicazione di immagini o deploy remoto come parte dei test.

## Review focus

1. Timeout del chiamante e disconnessione non devono liberare risorse ancora possedute dall'esecuzione: test dei task 2–3.
2. Body valido ma grande, annidato o frammentato non deve aggirare i budget: task 1 definisce fixture, task 2 le esegue.
3. Stato e header decisi dalla funzione non vanno confusi con errori di trasporto: task 2.
4. Build senza moduli non deve includere provider o OpenAPI estraneo: task 4.
5. Misure ottenute scartando richieste o includendo il generatore di carico nel PID del server sono invalide: task 5.

## Task 1 — Congelare fixture e ambiente

**File da creare:** `tests/contracts/manifest.json`, `tests/contracts/core-external.json`, `scripts/check_contract_inventory.py`, `docs/testing/local-environment.md`.

**Consuma:** checkout Java fissato dalla variabile `NANOFAAS_JAVA_ROOT`, in sola lettura. Le referenze sorgente sono quelle della matrice in `docs/ROADMAP.md`.

**Produce:** manifest JSON `schemaVersion: 1`, `sourceCommit`, `sources`, `cases`. `sourceCommit` è lo SHA Git atteso; `sources` associa ogni percorso relativo consultato al suo SHA-256. Un checkout assente, uno SHA Git diverso o un file con hash diverso fanno fallire il checker prima di produrre fixture utilizzabili. Nessun manifest parziale è un successo.

Formato v1 dei casi, da serializzare senza campi impliciti:

- `id`: stringa univoca; `sourcePath`: chiave di `sources`; `sourceTest`: `{path, name}`, con `path` anch'esso in `sources` e `name` del test letto. Se manca un test Java, usare `null` e documentare la derivazione in `decision`.
- `stage`: `M1` o `M2`; `setup`: `{functions: [], upstream: {status, headers, bodyBase64, delayMs}}` oppure `upstream: null`; il body dell'upstream è codificato in base64 per rappresentare anche dati binari.
- `request`: `{method, path, headers, json, bodyBase64}`; `headers` è un elenco di coppie per preservare ripetizioni; tra `json` e `bodyBase64` uno solo può essere non-null. Il valore JSON null come payload completo si rappresenta con `bodyBase64`.
- `expected`: `{status, requiredHeaders, forbiddenHeaders, jsonSubset, absentJsonPointers, bodyBase64, dynamicFields}`. Per body vuoto usare `bodyBase64: ""`; per confronto JSON usare `jsonSubset` e `bodyBase64: null`. `dynamicFields` associa JSON Pointer a uno dei validatori `uuid`, `timestamp`, `nonempty-string`; gli header dinamici sono specificati come `{validator: ...}` in `requiredHeaders`.
- `deviation`: `null` oppure `{reason, expectedForM1, untilMilestone: "M2"}`. `expectedForM1` ha la stessa struttura di `expected`, che resta sempre l'aspettativa Java.
- `decision`: `null` oppure `{reason, chosenBehavior, sourceReferences}` per discordanza tra codice/test/spec o aspettative senza test Java. Non inventare un test sorgente.

Questo formato serve ai casi HTTP singoli. Scenari con più chiamate o riavvii vengono aggiunti come test di integrazione nominati e referenziati, senza fingere che una singola richiesta descriva un lifecycle completo. Il checker verifica struttura, riferimenti, hash, campi obbligatori e mutua esclusione dei body.

- [x] Inventariare gli strumenti disponibili con versioni e OS; verificare anche daemon container, non solo il comando. Se Rust manca, documentare toolchain/linker necessari e preparare l'installazione locale nel perimetro consentito; non provare a creare una VM.
- [x] Estrarre fixture per: registrazione EXTERNAL valida e duplicata; campo sconosciuto; input mancante/null; funzione inesistente; risposta JSON, testo, binaria; marker di status; timeout waiter e upstream; enqueue senza modulo; stato esecuzione; body oltre limite; header falsificati e Connection nominations.
- [x] Aggiungere i rifiuti temporanei fissati nel design: idempotency header, retry esplicito/default, LOCAL/DEPLOYMENT, callback. Per catalogo volatile e configurazione persistente rifiutata definire test di processo separati. Conservare aspettative Java e scostamenti M1 distinti.
- [x] Leggere i test Java per fissare esattamente status, body, omissioni e default. Non usare il JSON prodotto dalla nuova implementazione come proprio oracolo.
- [x] Scrivere `check_contract_inventory.py` con `main() -> int`: fallisce per ID duplicato, fonte inesistente, SHA divergente o caso senza aspettative. Verificare che un manifest con duplicati fallisca e quello valido passi.
- [x] Eseguire `python3 scripts/check_contract_inventory.py --source "$NANOFAAS_JAVA_ROOT"`; verificare hash dei file SDK tracciati prima/dopo. Consegnare evidenza e distinguere aspettative lette dal codice da risposte ottenute eseguendo Java.
- [x] Codex rivede fixture, ambiente e scostamenti prima di approvare il task successivo.

## Task 2 — Server EXTERNAL con percorso reale

**File previsti:** `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `crates/protocol/src/lib.rs`, `crates/control-plane/{Cargo.toml,src/lib.rs,src/main.rs,src/api.rs,src/dispatch.rs,src/state.rs}`, `crates/control-plane/tests/external_contract.rs`.

**Interfacce da fissare dopo task 1:** modelli derivati dalle fixture; `router(state: AppState) -> axum::Router`; `AppState::new(config: Config) -> Result<AppState, ConfigError>`; bootstrap su indirizzi configurabili, con porte effimere nei test. Nomi interni ulteriori sono lasciati all'implementatore.

- [x] Scrivere prima test HTTP fallenti per fixture M1: registrazione/list/get/delete EXTERNAL in memoria, invoke, GET execution, enqueue 501, health sulle route compatibili.
- [x] Implementare forward verso upstream loopback reale, envelope e header; distinguere 408 del waiter, 504 upstream, 502 trasporto e risposte decise dalla funzione. Nessun canale senza capacità.
- [x] Implementare limiti minimi su body, esecuzioni e byte trattenuti e testare il rilascio su successo/errore/timeout/disconnessione. Le richieste del benchmark dichiarano `maxRetries: 0`; la slice non viene pubblicizzata come core completo.
- [x] Applicare i rifiuti esatti e il flag di avvio della tabella M1 nel design. Aggiungere TTL e limite in byte alla retention minima dei risultati; nessuna mappa senza limite in attesa di M2.
- [x] Verificare `cargo test -p nanofaas-control-plane --locked`, `cargo fmt --all -- --check` e `cargo clippy -p nanofaas-control-plane --all-targets --locked -- -D warnings`. Eseguiti con la toolchain locale.
- [x] Codex verifica diff e test; nessuna accettazione sulla sola compilazione.

## Task 3 — CLI minima e integrazione

**File previsti:** `crates/cli/{Cargo.toml,src/main.rs,src/client.rs,tests/core_commands.rs}`.

**Consuma:** il protocollo e il server accettati nel task 2. **Produce:** binario `nanofaas`, sottoinsieme esplicito di comandi `fn apply/list/get/delete`, `invoke`, `exec get`, endpoint configurabile.

- [x] Fissare prima i test per exit code, stdout/stderr e request body leggendo i corrispondenti comandi Java; una funzione che sceglie un errore HTTP non è automaticamente un errore di trasporto.
- [x] Implementare e testare CLI contro processo server locale e upstream reale; evitare dipendenza della CLI dalla crate server.
- [x] Verificare test CLI e quelli server toccati. Documentare comandi mancanti, da completare in M5.

## Task 4 — Composizione minima verificabile

**File previsti:** `xtask/{Cargo.toml,src/main.rs,src/modules.rs}`, descrittori e fixture sotto `tests/composition/`; `build.rs` del server solo se necessario per manifest e controlli di compilazione.

**Consuma:** copia versionata dei 13 descrittori in `tests/composition/descriptors/`, con origine e SHA-256 in `tests/composition/source.json`. Il checkout Java non è necessario alle normali build. **Produce:** comando di validazione selezione esatta, manifest artefatto `schemaVersion: 1` con `requestedModules`, `effectiveModules`, `dependencyFeatures`, `sourceCommit`, `lockfileSha256`, `target`, `rustcVersion`, `profile`, `tls`, `binarySha256`; OpenAPI coerente con le route implementate. Non include implementazioni fittizie dei moduli mancanti.

- [x] Test fallenti: core vuoto valido; due provider invalidi; autoscaler senza queue invalido; forecasting-wasm senza forecasting invalido; nessuna attivazione automatica; modulo noto ma non implementato rifiutato dal comando di build.
- [x] Implementare selezione minima e guardie della build diretta. Il validatore distingue selezione architetturalmente valida da build attualmente realizzabile.
- [x] Testare `requestedModules != effectiveModules` come errore; preset core costruibile e java-default valido ma ancora non costruibile. Le feature delle dipendenze non devono essere confuse con moduli applicativi.
- [x] Servire `/openapi.yaml` con sottoinsieme core e scostamenti M1 documentati; testare corrispondenza metodo/path con l'inventario route API, separato dal management.
- [x] Verificare dipendenze del binario core. Implementare build-metadata minimo dietro feature propria come requisito M1: identità e moduli del manifest, campi HTTP derivati dalle fixture del modulo. La build core ne resta priva. Testare core e core+build-metadata separatamente.

## Task 5 — Misurare e decidere i budget

**File previsti:** `scripts/measure_local.py`, `docs/testing/footprint-protocol.md`; risultati grezzi in `artifacts/footprint/` esclusi da Git, riepilogo verificabile in `docs/testing/` con hash e percorso delle prove.

**Interfaccia prevista:** `python3 scripts/measure_local.py --binary <path> --manifest <json> --output <directory>` avvia soltanto processi locali, registra PID distinti, termina i propri processi e non tocca altri servizi. Verifica l'hash del binario contro il manifest del task 4; gli argomenti sperimentali sono espliciti e registrati insieme al dump della configurazione validata, mai dedotti dal nome del file.

Report JSON v1: `environment` (CPU/RAM/OS), `artifact` (manifest verificato, byte binario e librerie dinamiche, byte immagine nullable e motivo), `configuration` (moduli, percorso direct/queue, limiti, timeout, retry, TLS, logging), `workload`, `trials`, `summary`, `inconclusiveReasons`. Ogni trial include `offered`, `sent`, `completed`, `rejected`, `errors`, `outstanding`, `rssSamplesBytes`, `sampledPeakBytes`, `kernelVmHwmBytes`, `cpuSeconds`, statistiche latenza e durata. `rejected` è il sottoinsieme delle risposte completate con rifiuto; errori di trasporto sono separati. `offered` conta gli arrivi programmati anche quando non è disponibile uno slot client. Conservare campioni grezzi, tre trial e mediana; rate mancato o provenienza incompleta rende il confronto inconclusivo.

- [x] Verificare il sampler con un processo noto e il generatore con upstream controllato; dimostrare che gli errori e il rate non sostenuto compaiono nel report.
- [x] Eseguire release core, tre ripetizioni del protocollo nel design e cinque cicli carico/drain sulle capacità M1. I carichi idempotenti completi sono rinviati a M2 e segnati non eseguiti, non passati. Riportare footprint del server separato da CLI, upstream e driver; immagine assente non equivale a zero byte.
- [x] Confrontare con Java solo se eseguibile localmente con stessa configurazione; altrimenti consegnare una baseline Rust assoluta, senza percentuali di miglioramento inventate.
- [x] Nel confronto Java/Rust verificare core senza moduli, percorso diretto, retry 0, timeout/limiti/TLS uguali. `compat` è un profilo di configurazione, non abilita java-default. Compilare eventuale baseline Java in un checkout locale separato per non interferire con il lavoro upstream.
- [x] Codex esamina costo dominante, anomalie di memoria e variabilità; sceglie budget realistici per M2 e una sola ottimizzazione mirata se utile. Superare 20/30/64 MiB non è un fallimento automatico.

Accettazione: [baseline M1](../../testing/footprint-m1-baseline.md). Eseguiti tre trial e cinque cicli; il confronto nominale resta inconclusivo per uno slot perso dal driver. Nessun confronto Java eseguito: relativo controllo di equivalenza non applicabile. Accettata la fattibilità assoluta, senza introdurre soglie rigide né ottimizzazioni premature.

## Handoff a DeepSeek

Il primo incarico autorizzabile è **solo task 1**, con sorgenti Java in sola lettura e scrittura limitata al repository Rust. Per ogni incarico successivo Codex aggiorna il dettaglio sulla base delle prove precedenti. Nessuna delega generica del tipo “implementa tutto NanoFaaS”.
