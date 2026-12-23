# NanoFaaS Rust

Porting del control plane, dei 13 moduli e della CLI di NanoFaaS, progettato per ridurre dimensione degli artefatti e consumo di memoria su sistemi edge. Gli SDK multilinguaggio esistenti restano invariati.

**Stato attuale.** Su Linux tutti e 13 i moduli sono selezionabili con
Cargo e `xtask`. Docker, Kubernetes e containerd sono provider alternativi.
La [ricetta Docker one-shot](recipes/docker-one-shot.yaml) usa gli stessi
cinque moduli di `cli-offload`. Su tag e avvio manuale la CI verifica la selezione predefinita e
una variante temporanea con `sync-queue`. I test di libreria usano Docker
simulato per gli epoch manuali e schedulati. Lo smoke test verifica
l’invocazione sul singolo server assemblato. In queste prove Linux la CI usa anche
il workload diagnostico della suite Java per verificare l’epoch manuale,
la schedulazione e l’inoltro tra due server Docker per ciascuna variante.
Le prove storiche con lo SDK Rust originale e la coda coprono V1 manuale e
schedulato e l’inoltro tra due nodi in V1 e V2. La composizione, i limiti
e il lavoro ancora aperto sono nella [roadmap](docs/ROADMAP.md#composizione-pubblica-e-lavoro-residuo).

Il checkpoint di riferimento del core Linux x86_64 occupa **7,24 MiB** in release. La ripetizione del
carico di riferimento ha misurato **7,95 MiB di picco RSS mediano** e
ha completato tutte le 209.999 richieste inviate. Il generatore ha
saltato uno slot. I risultati valgono per richieste JSON da 1 KiB,
concorrenza 16 e retry disabilitato. [Misura e protocollo](docs/testing/composition-progress.md#ripetizione-nominale-con-affinità-cpu)

Il [bundle locale Docker one-shot](docs/testing/composition-progress.md#bundle-locale-docker-one-shot)
include il control plane, la funzione di prova originale, l’OpenAPI
servito, i manifest e i checksum.

Il server vive in `platform/control-plane/app` e usa i crate obbligatori in
`platform/control-plane/core`. Le implementazioni e i test dei moduli vivono in
`platform/modules`. La CLI in `crates/cli` compone i propri moduli senza
dipendere dal runtime di esecuzione.

## CLI selezionata dalla ricetta

Le ricette locali usano lo schema v3 e JDK 25. Gradle risolve il
[plugin 0.3.0](https://plugins.gradle.org/plugin/io.github.nanofaas.build/0.3.0)
dal Plugin Portal usando la versione fissata in `gradle.properties`.

```sh
./gradlew assembleRecipeCli -Precipe=recipes/cli-offload.yaml -PrecipeCliOutput=target/cli-offload
```

Da un checkout pulito, `assembleRecipeCli` verifica API e CLI senza compilare
il server. In `target/cli-offload/distribution.json` il campo `artifact` del
componente `cli` indica la directory del binario e di `artifact-manifest.json`.
Con `cli.build.mode: rust`, anche `assembleRecipe` include la CLI accanto al server.
Senza JDK si può usare `cargo run --locked -p xtask -- build --cli --preset core --profile dev --output target/core-cli`.
I selettori espliciti accettano anche `--modules` oppure `--module-sources-file`
per le origini esterne. La verifica della CLI è sempre attiva.

Per confrontare Gradle e xtask da un checkout pulito eseguire
`python3 scripts/test_gradle_parity.py` con PyYAML installato. Solo per i processi
di confronto il test imposta `CARGO_INCREMENTAL=0`, `CARGO_PROFILE_DEV_DEBUG=0`
e `CARGO_PROFILE_TEST_DEBUG=0`. In questo modo i simboli di debug non includono
percorsi temporanei diversi su macOS. Il test confronta i manifest completi e
ricalcola separatamente il digest di ogni binario.

La [guida della CLI](docs/testing/cli-recipes.md) descrive i comandi e il
confronto delle 36 operazioni pubbliche con Java.

## Integrazione continua

La [CI GitHub Actions](.github/workflows/ci.yml) parte sui push a `main`, sulle
pull request e su richiesta. Come nella CI Java, esegue separatamente i test
del core, le composizioni con moduli e i controlli architetturali. La matrice
Rust esegue i test Docker di libreria e i test di processo per code, P2P e
offload, oltre ai test mirati dei provider Kubernetes e containerd. I test che
richiedono un daemon reale o fixture esterne sono eseguiti separatamente
secondo le [istruzioni di accettazione](docs/testing/port-acceptance.md).

Per una PR limitata a moduli noti, la [selezione CI](scripts/ci_matrix.py)
esegue le ricette e i provider che includono almeno un modulo modificato,
oltre a core, architettura e parità CLI. Per i test locali esplicitamente
riconosciuti basta il job core. Una modifica solo descrittiva passa dal
controllo dei riferimenti. Su `main` si riusa una PR verde soltanto a parità
di workflow, base e albero Git. Su Linux AMD64, PR e push a `main` con modifiche condivise o diff
non disponibile verificano sette composizioni. Le ricette `combined` e `peers`
coprono le due code, runtime-config e offload. I tag `v*` e l'avvio manuale
aggiungono le quattro ricette isolate, gli assemblaggi dei provider e le
prove Docker one-shot con e senza coda sync.
Per vedere la selezione locale di una PR usa `REGULAR_CI=true PR_BASE=$(git merge-base origin/main HEAD) python3 scripts/ci_matrix.py`.
Il confronto considera i commit fino a `HEAD`, incluse cancellazioni e rinomine.

Per ripetere i controlli di base in locale con la toolchain del repository:

```sh
cargo fmt --all -- --check
cargo test --locked --workspace --no-fail-fast
python3 tools/java-oracles/verify_test_port_inventory.py
cargo fetch --locked
cargo fetch --locked --manifest-path tools/architecture/Cargo.toml
sh scripts/check_architecture.sh
```

I comandi e le feature dei provider sono nel workflow. Il job containerd
richiede `protoc`. Il [contratto architetturale](docs/architecture/README.md)
descrive il perimetro dei controlli, incluse feature, macro e codice dei test.

## Misure locali

I [benchmark Rust di NanoLab](https://github.com/Nanofaas/nanolab/tree/main/scripts/rust)
gestiscono il carico, i confronti e i report. Qui restano la build con manifest,
le sonde di correttezza e la copertura del codice Rust con
`scripts/measure_rust_coverage.sh`. Le sonde usate dai benchmark richiedono un
checkout Rust compatibile. Per riprodurre le misure storiche con i vecchi
percorsi usare la revisione indicata nel singolo rapporto.

## Primi checkpoint del porting

**Baseline M1.** Il core EXTERNAL, il lifecycle, la CLI minima e la composizione degli artefatti sono verificati. Il core release della baseline M1 occupa **6,97 MiB**; la [baseline prolungata](docs/testing/footprint-m1-baseline.md) ha osservato **9,10 MiB di picco RSS mediano**, con tutti gli otto drain a zero. Il protocollo nominale resta inconcludente per un singolo slot perso dal generatore su 210.000: nessun errore nelle 209.999 richieste inviate. Questi dati accettano la fattibilità, non certificano il footprint del port completo. Le [callback a singolo tentativo](docs/testing/callback-progress.md) sono accettate; il [retry limitato](docs/testing/retry-progress.md) è accettato dopo revisione indipendente e verifiche SDK/CLI/TLS. L'[idempotenza](docs/testing/idempotency-progress.md) Task 3b è accettata dopo revisione indipendente. Il [catalogo persistente](docs/testing/catalog-progress.md), inclusi registro, PATCH e avvio, è accettato dopo revisione indipendente e prove di riavvio (Tasks 4a–4b). Il dispatch di identità è riservato ai test. Le correzioni di [compatibilità HTTP Task 5b1](docs/testing/http-compatibility-progress.md) e i [sette charset D12 Task 5b2](docs/testing/text-charset-progress.md) sono accettati dopo revisione indipendente.

L’incremento [async-queue HTTP/ownership](docs/testing/m3-async-queue-progress.md)
e le [metriche per funzione e percorso](docs/testing/m3-queue-admission-metrics-progress.md)
sono accettati dopo revisione indipendente e prove locali. Anche la
[coda sincrona integrata](docs/testing/m3-sync-queue-release-diagnostic.md) è ora
accettata, da sola e insieme alla coda asincrona. Il [controller di concorrenza](docs/testing/m3-concurrency-governor-progress.md)
è accettato nelle tre composizioni con code. Le verifiche successive sono registrate
nella [roadmap](docs/ROADMAP.md#composizione-pubblica-e-lavoro-residuo).

La [misura intermedia M2](docs/testing/m2-core-checkpoint-footprint.md) sul commit `8e63f8c` rileva **7,60 MiB di eseguibile** e **6,70 MiB di picco RSS** in una prova breve: 40 richieste di carico completate senza errori e due drain dei contatori monitorati a zero. Il protocollo è abbreviato e non certifica il port completo.

Dopo l’integrazione del trasporto HTTP, la [misura breve del core `53ab66a`](docs/testing/m2-http-transport-footprint.md) rileva **7,05 MiB di eseguibile** e **5,28 MiB di picco RSS**: 40 richieste di carico completate senza errori e due drain dei contatori a zero. È un controllo intermedio HTTP, non una certificazione del port completo o del protocollo nominale.

- [Design e decisioni architetturali](docs/superpowers/specs/2026-12-01-rust-port-design.md)
- [Configurazione a caldo e verifica locale](docs/testing/runtime-config.md)
- [Milestone e criteri di accettazione](docs/ROADMAP.md)
- [Confini architetturali e supervisione incrementale](docs/architecture/README.md)
- [Verifica degli strumenti e limiti delle scansioni](docs/architecture/tool-evaluation.md)
- [Revisione del porting e misure di copertura](docs/testing/quality-review.md)
- [Piano della prima milestone](docs/superpowers/plans/2026-12-01-local-feasibility.md)
- [Revisione del contributo DeepSeek](docs/reviews/2026-12-01-deepseek.md)

Il riferimento è [NanoFaaS Java](https://github.com/Nanofaas/nanofaas-control-plane-java), inizialmente al commit `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Gli aggiornamenti upstream vengono valutati esplicitamente, senza spostare la baseline durante una verifica.

Codex mantiene architettura, piano e revisione. DeepSeek, tramite Claude Code con effort `xhigh`, contribuisce all'analisi e implementa incarichi circoscritti. Ogni consegna richiede verifica indipendente. Tutte le verifiche di esecuzione avvengono localmente, senza creare VM.

Il primo incremento [async-queue](docs/testing/m3-async-queue-progress.md) è
accettato dopo revisione indipendente: `:enqueue`, retry nella coda, callback,
idempotenza, archivio asincrono leggibile e drenaggio delle risorse. Non aggiunge
dipendenze e resta disabilitato nel core. M3 e la parità delle metriche della coda
restano aperti. La [prova release breve con async-queue](docs/testing/m3-async-queue-release-diagnostic.md)
misura **7,42 MiB di eseguibile** e **5,63–6,25 MiB RSS nei tre checkpoint** di
una coda di 16 invocazioni: non è una misura del picco o del port completo.

Le [metriche per funzione e percorso sync/async](docs/reviews/2026-12-03-queue-admission-metrics-root-review.md)
sono ora accettate: profondità, chiamate in corso, capacità, backlog dispatchabile,
ammissioni, rifiuti e replay. Riutilizzano lo stato esistente senza nuove dipendenze.
Contatori aggregati e distribuzioni dei tempi restano da completare.

La [coda sincrona](docs/reviews/2026-12-03-sync-queue-root-review.md) è accettata:
politica di profondità/attesa stimata, deadline, retry da chiamate inizialmente
dirette, replay e metriche con filtro BASIC/SOAK. Con entrambe le code il
[release verificato](docs/testing/m3-sync-queue-release-diagnostic.md) occupa
**7,51 MiB**, con **5,59–6,21 MiB RSS nei tre checkpoint** della prova a 16
invocazioni. Sono misure brevi, non un limite di memoria o il footprint finale.

I [cinque contatori applicativi e gli esiti del cambio scheduler](docs/reviews/2026-12-03-application-counter-root-review.md)
sono accettati nelle composizioni core/async/sync/combinate: enqueue, rifiuto della
coda, dispatch, retry e timeout del chiamante. Sono accettati anche i [contatori di esito/cold/warm](docs/reviews/2026-12-03-outcome-counter-root-review.md),
con distinzione fra conclusione attiva e scadenza passiva. Timer e profilo ADVANCED sono ora accettati nel successivo incremento. Nessuna nuova dipendenza o
modifica agli SDK.

I [contatori generici di ammissione e replay nel core](docs/reviews/2026-12-03-core-path-counter-root-review.md)
sono accettati dopo la matrice indipendente sulle quattro composizioni e 25 nuove
prove di processo. I gauge di carico restano legati ai moduli di coda, come nel
wiring Java. Timer e profilo ADVANCED sono ora accettati; il controllo del carico resta aperto.

## Avvio del core senza moduli

Richiede la toolchain indicata in `rust-toolchain.toml` e un linker C disponibile.
Sulla macchina di sviluppo, la toolchain locale si attiva con
`source .local/toolchain-env.sh` (file locale non versionato).

```bash
cargo run -p nanofaas-control-plane --locked
```

API su `127.0.0.1:8080`, probe su
`http://127.0.0.1:8081/actuator/health`. Il catalogo è persistente per default
nel percorso Java `build/nanofaas/functions.json`, relativo alla directory di
lavoro del processo; `--catalog-path PATH` lo sostituisce e
`NANOFAAS_REGISTRY_PATH` fornisce lo stesso default quando il flag è assente
(il flag vince). `--catalog-max-bytes N` limita il documento serializzato
(default provvisorio 8 MiB). Il catalogo viene caricato prima di aprire le
porte; un catalogo malformato, con schema sconosciuto o oltre i limiti blocca
l'avvio senza servire porte. Il core gestisce
registrazione/lista/lettura/cancellazione, PATCH secondo il contratto Java,
invocazioni EXTERNAL con retry limitati (default Java `maxRetries: 3`), callback,
stato delle esecuzioni e binding idempotente per `Idempotency-Key` non blank
(replay condiviso, 409 pending, 410 su outcome evitto, 429 sul budget chiavi).
Per le nuove registrazioni, `DEPLOYMENT` è il valore predefinito. In assenza
di un provider, una richiesta valida riceve `503 SERVICE_UNAVAILABLE` anche
se include `endpointUrl`. Per inoltrare le invocazioni a un endpoint esistente
indicare esplicitamente `executionMode: EXTERNAL`.

Le intestazioni `X-NanoFaaS-Offload-*` sono riservate al protocollo di inoltro.
Su `POST /v1/functions/{name}:invoke` anche il core senza modulo offload
rifiuta i metadati one-shot incompleti con HTTP 400, codice
`INVALID_ONE_SHOT_METADATA`, prima di chiamare la funzione. Il solo marcatore
`X-NanoFaaS-Offload-Hop` identifica un inoltro ordinario.

Prima di aggiornare un catalogo esistente, salvare una copia di
`build/nanofaas/functions.json` o del file configurato. Con la versione
precedente rimuovere le registrazioni `LOCAL`. Per conservarne la funzionalità
serve un endpoint HTTP esplicito o un deployment gestito. Il server rifiuta
`LOCAL` ed `ECHO` con HTTP 400 e interrompe il ripristino di un catalogo che
li contiene senza modificarlo.

Il valore esplicito di `timeoutMs` deve essere compreso fra 1 e 300000 ms,
estremi inclusi. Il limite vale per registrazione, PATCH, caricamento e
salvataggio del catalogo. Prima di aggiornare, correggere con la versione
precedente i valori fuori intervallo. Una PATCH che omette il campo o usa
`null` mantiene il timeout corrente.

Per le sole funzioni gestite, `PATCH /v1/functions/{name}` e `fn update`
accettano anche `image` ed `env`. Per esempio, `{"image":"repo/echo:v2","env":{"REV":"2"}}`
sostituisce l'intero ambiente utente. Usare `{}` come valore di `env` per
svuotarlo. Campi omessi o nulli mantengono il valore precedente. Per una
funzione `EXTERNAL` entrambi i campi producono HTTP 400, anche se la stessa
richiesta modifica altre proprietà.

GET restituisce la configurazione desiderata. Se la risposta contiene
`X-Nanofaas-Update-Pending: true`, ripetere la stessa PATCH dopo aver corretto
il problema del provider. Una modifica salvata ma non applicata può restituire
`409 FUNCTION_APPLICATION_PENDING`. Anche `fn apply` reinvia il template
esplicito di un deployment gestito per consentire il recupero.

Docker verifica l'impronta di immagine e ambiente. Per container storici senza
impronta può confrontare solo timeout e immagine disponibile. Containerd conserva
nel catalogo il progresso della sostituzione per indice. Con una sola replica
la funzione può essere temporaneamente indisponibile. Kubernetes riallinea il
container `function` al catalogo anche al riavvio. Le variabili aggiunte a mano
a quel container vengono rimosse. Per verificare la convergenza con gli
EndpointSlice serve il permesso `list` sui Pod del namespace.

Il recupero Docker accetta solo prefissi con hash del nome della funzione.
Per containerd serve il record di proprietà con versione 2. Prima di
aggiornare, rimuovere con il server precedente le registrazioni con prefissi
senza hash o record v1 e verificare la rimozione delle relative risorse.
Registrarle di nuovo dopo l’aggiornamento. Il server non adotta né elimina
risorse sulla base delle vecchie identità.

Il trasporto `ECHO` appartiene al grafo di test di Cargo. Le suite di
integrazione usano un processo dedicato. Per le misure end-to-end usare
una normale build da ricetta e un worker HTTP reale. Per isolare il costo
del control plane, i soli microbenchmark possono usare il trasporto di test.
Non distribuire il binario che Cargo prepara per i test.

Le funzioni gestite già salvate con provider non disponibile restano record di
recupero nascosti, riservano il nome e rispondono 409
`FUNCTION_APPLICATION_PENDING`; un DELETE non le dimentica finché il backend non
è disponibile. Per registrare funzioni `DEPLOYMENT` e gestire le repliche, selezionare
un provider nelle ricette descritte nella sezione [Build con manifest](#build-con-manifest).
La coda asincrona è disponibile con la feature opzionale `async-queue`; il core
senza moduli continua a rispondere 501 a `:enqueue`. Vedere
[funzionalità e limiti verificati](docs/testing/server-progress.md),
[catalogo M2 Task 4](docs/testing/catalog-progress.md),
[retry M2 Task 2b](docs/testing/retry-progress.md) e
[idempotenza M2 Task 3b](docs/testing/idempotency-progress.md).

### Persistenza per i moduli

Il contratto `nanofaas_core_api::persistence::ModuleRecordStore` è disponibile
anche da `nanofaas_control_plane::persistence`. In fase di composizione si passa
al modulo il valore `Arc<dyn ModuleRecordStore>` ottenuto da
`AppState::module_records()`. Lo stato del control plane condivide un solo archivio.
Con `--experimental-in-memory` restituisce `None`. Le operazioni sono bloccanti.
Da un task asincrono usare `tokio::task::spawn_blocking`.

```rust
use nanofaas_core_api::persistence::{ModuleRecordStore, RecordStoreError};

fn example(records: &dyn ModuleRecordStore, snapshot: &[u8]) -> Result<(), RecordStoreError> {
    records.put("chain", "run-42", snapshot)?;
    let saved = records.get("chain", "run-42")?;
    let keys = records.list("chain")?;
    let removed = records.delete("chain", "run-42")?;
    Ok(())
}
```

Come in Java, il primo salvataggio crea `<percorso-catalogo>.records/<namespace>/<chiave>.record`.
Il valore è una sequenza di byte, anche vuota. Ogni modulo usa un namespace fisso
con al massimo 1.024 record da 1 MiB ciascuno. A quota piena si possono ancora
sostituire le chiavi esistenti. I nomi iniziano con una lettera ASCII minuscola
o una cifra e ammettono anche `-` e `_`. Il namespace ha al massimo 64 caratteri.
La chiave ammette anche il punto e arriva a 128 caratteri. `list` ordina le chiavi.
Per una chiave assente `get` restituisce `None` e `delete` restituisce `false`.

`Io` segnala errori di validazione, capacità o accesso. `NotCommitted` indica
che il valore precedente è intatto. Con `CommitUncertain` la modifica è visibile
ma la sincronizzazione della directory è fallita. Rileggere la chiave prima
di decidere se ripetere l'operazione. L'atomicità vale per una singola chiave.
Riservare il volume a un solo control plane e includere la directory nel backup.
I namespace separano i dati di moduli fidati. L'API è interna, senza route HTTP.

Con P2P attivo, `--nanofaas.p2p.state-record=edge-1` (oppure
`NANOFAAS_P2P_STATERECORD=edge-1`) conserva l'identità, i peer e le impostazioni
runtime nel namespace `p2p-discovery`. Come in Java, il record contiene solo lo
stato YAML del nodo. Usare una chiave stabile per nodo e un catalogo persistente.
Un record illeggibile blocca l'avvio per non sovrascrivere l'identità.
Per mantenere il documento YAML con le sezioni `config` e `state` usare invece
`--nanofaas.p2p.state-file`. Le due opzioni si escludono. Senza entrambe lo
stato P2P resta in memoria. Cambiare opzione non trasferisce i dati.

Il provider containerd usa lo stesso contratto con un archivio dedicato alle
ricevute CNI. La directory `nanofaas.containerd.cni-cache-directory` è già
registrata nel catalogo per il recupero. Restano invariati i file `<token>.json`,
il limite di 4 KiB per ricevuta e il controllo del proprietario prima di aggiornare
o rimuovere una ricevuta. Il catalogo controlla il numero dei tentativi, senza
applicare la quota della directory `.records` alla cache CNI. Includere anche
questa directory nel backup.

## Checkpoint di configurazione M2

Gli stati dei task in questa sezione si riferiscono al relativo checkpoint.

La consegna **M2 Task 5b3a** (accettata dopo verifica indipendente) riconosce
venti input canonici Java per i meccanismi già esistenti: le due porte, il
percorso del catalogo, i profili metriche `basic`/`advanced`/`soak`, i tre limiti
dell'execution store, gli undici limiti di invocation-capacity (escluso
`max-input-references`) e la dimensione/idle timeout del client HTTP. Il
successivo **M2 Task 5b3b** (accettato dopo verifica indipendente)
aggiunge i cinque input di durata canonici: `ttl`, `sync-ttl` e `max-lifetime`
dell'execution store, più `initial-backoff` e `max-backoff` del retry. Il
convertitore Spring Boot/JDK preserva i nanosecondi; `sync-ttl` viene limitato
a `ttl` alla precisione piena, i valori dello store devono rientrare nel range
`long` di nanosecondi usato da Java. Per questi parametri usare
`--nanofaas.execution-store.ttl`, `--nanofaas.execution-store.max-keys`,
`--nanofaas.retry.initial-backoff` e `--nanofaas.retry.max-backoff`.
Sono accettate sia le forme `--nanofaas.<property>=value` sia
`--nanofaas.<property> value`, oltre a `--server.port` e
`--management.server.port`; precedenza CLI (ultima occorrenza, alias inclusi) >
ambiente > default. I valori canonici applicano la normalizzazione Java,
mentre i flag Rust preesistenti mantengono la validazione stretta. Il limite canonico di
ingress si applica anche ai corpi JSON di registrazione, PATCH e callback.
`--dump-config` riporta i valori effettivi senza leggere il catalogo o aprire
porte, con le durate nella forma esatta `{secs,nanos}`. La consegna successiva
**M2 Task 5b3c1** (accettata dopo revisione indipendente) aggiunge
`nanofaas.rate.max-per-second` / `NANOFAAS_RATE_MAXPERSECOND`: un intero Java
con segno, default `1_000_000`, con precedenza CLI > ambiente > default. Zero e
valori negativi sono configurazione valida e rifiutano le invocazioni senza
bloccare l'avvio. Il limite è GLOBALE, una finestra fissa di secondi epoch
condivisa da tutte le funzioni, non un token bucket né un limite per funzione;
il rifiuto è un `429` vuoto con `Retry-After: 1` deciso prima del parsing JSON
e della ricerca nel catalogo, con drenaggio del corpo entro il limite di
ingress e `413` per i corpi dichiarati o trasmessi oltre il limite. Si applica
solo a `POST /v1/functions/{name}:invoke` e `:enqueue`, anche con i due punti
percent-encoded; il matching segue il `PathPattern` Spring 7.1 eseguito: un nome
catturato vuoto (`:invoke` o `%3Ainvoke`) è comunque un'invocazione, i parametri
matrix letterali (`;v=1`) sono rimossi da ogni segmento RAW prima della
percent-decodifica, mentre `%3B` resta parte del nome e la query non viene
toccata. Registrazione, callback, gestione e probe non consumano la quota. Gli
altri input dell'inventario — provider, coda, moduli e impostazioni
Spring/JVM — restano diagnosticati esplicitamente come non supportati:
Task 5b3 e M2 restano aperti. Vedere
[avanzamento configurazione](docs/testing/configuration-progress.md).

La consegna **M2 Task 5b3d** aggiunge i quattro `nanofaas.defaults`
(timeout, concorrenza, dimensione coda e retry), portando il totale a 31
proprietà canoniche in quella consegna.
I default invalidi sono rifiutati all’avvio secondo D13; zero retry resta valido.
I campi espliciti prevalgono e le funzioni già salvate conservano i valori risolti.
Vedere [prove e compatibilità](docs/testing/function-defaults-progress.md).

La consegna **Slice 4 del pool HTTP** espone gli otto input canonici rimanenti
(`connect-timeout-ms`, `max-connections`, `pending-acquire-max-count`,
`pending-acquire-timeout-ms`, `max-life-time-ms`, `eviction-interval-ms`,
`inactive-pool-dispose-interval-ms`, `pool-inactivity-ms`), per un totale
corrente di **39 proprietà canoniche**. I valori seguono il Binder Java:
`null`/vuoto usa il default, gli spazi soli sono malformati, la sintassi numerica
Spring e il range `int` sono rispettati; il cap fisico non positivo normalizza a
500 e il pending non positivo deriva `2 x max` con overflow `int` con segno che
blocca l’avvio, mentre un pending esplicito positivo lo bypassa. I timer
configurati hanno effetti reali: timeout TCP per singolo indirizzo sequenziale
(DNS escluso, TLS resta 10 s), timeout di acquisizione, idle/lifetime e tre
cadenze di manutenzione indipendenti. `--max-api-connections` resta separato.
Vedere [prove e limiti](docs/testing/http-pool-configuration-progress.md).

La consegna **M2 Task 5b3c2** è accettata dopo verifica indipendente:
aggiunge `nanofaas.invocation-capacity.max-input-references` /
`NANOFAAS_INVOCATIONCAPACITY_MAXINPUTREFERENCES`, intero Java positivo, default
`64`, con la precedenza CLI > ambiente > default già accettata. Il limite conta
il proprietario canonico di base (una referenza) e ogni tentativo fisico che
può ancora leggere l'input; non è la complessità dell'albero JSON né
`Arc::strong_count`, e non è un budget di heap, ingress o output. Ogni lettore
fisico possiede un guard RAII fino al drain reale del trasporto (successo,
timeout, cancellazione, errore di dispatch o shutdown). Un rifiuto al limite
completa l'esecuzione con il risultato warm `INPUT_CAPACITY_EXHAUSTED` e
messaggio `canonical input reader limit reached`, senza contattare l'upstream, e risponde con l'involucro di errore Java
(`200`, `status:"error"`, `statusCode:null`), non con un `429` inventato. La
base viene rilasciata al settlement logico, separatamente dal drain fisico; il
gauge diagnostico `input_references` torna a zero e callback duplicati o
obsoleti non possono rilasciare due volte. Con `max-input-references: 1` le
invocazioni EXTERNAL falliscono prima del dispatch; con `2` un'invocazione
ordinaria riesce e due esecuzioni non consumano il limite l'una dell'altra.
Task 5b3 e M2 restano aperti.

La consegna **M2 Task 5c1** (accettata dopo verifica indipendente) condivide
i corpi JSON codificati delle risposte `:invoke` tra waiter iniziali e replay
keyed dello stesso terminale immutabile. Una mappa nativa limitata a 128 voci di
metadati in `AppState` conserva solo riferimenti deboli a un buffer di lunghezza
esatta, posseduto da `Bytes::from_owner` finché una consegna HTTP lo trattiene;
in questo primo incremento il GET dello stato restava invariato. Non cambiano limiti pubblici,
errori di ammissione o dipendenze. La condivisione riduce solo le serializzazioni
ripetute: output distinti, buffer transitori di decodifica/codifica, retention
dei retry falliti e metadati di registro/header/chiavi richiedono ancora il
budget aggregato di Task 5c2. Task 5c e M2 restano aperti e nessun footprint
edge finale è certificato. Vedere
[condivisione delle consegne](docs/testing/delivery-sharing-progress.md).

**M2 Task 5c2a** è accettata: anche le risposte terminali di
`GET /v1/executions/{id}` condividono la serializzazione, verificando prima
l'archivio a ogni lettura. Scadenza/evizione continuano a produrre 404 e lo
stato in corso resta dinamico. La prova debug con dodici lettori GET lenti
di un risultato da 8 MiB è scesa da 126,25 a 37,79 MiB RSS; 451 test workspace e
integrazioni CLI/TLS/SDK passano. Restano budget aggregati e buffer di ingresso;
nessun footprint finale è certificato. [Prova e limiti](docs/testing/status-delivery-diagnostic.json).

**M2 Task 5c2b** isola la capacità management: otto connessioni dedicate
permettono ai probe di rispondere anche con tutti i 1.024 posti API occupati.
Entrambi i listener rifiutano subito i socket eccedenti. La correzione è
verificata con 453 test workspace e prove TCP di saturazione in entrambe le
direzioni. [Evidenza e limiti](docs/testing/management-capacity-progress.md).


## Profilo edge per payload piccoli

Esempio opt-in con 16 socket API, richieste JSON fino a 64 KiB e risposte
upstream fino a 1 MiB per tentativo.

```bash
cargo run -p nanofaas-control-plane --locked --release -- \
  --max-api-connections 16 \
  --nanofaas.invocation-capacity.ingress-body-bytes=65536 \
  --nanofaas.http-client.max-in-memory-size-mb=1
```

Il limite in ingresso si applica anche a registrazioni, PATCH e callback. I
socket API eccedenti vengono chiusi subito, senza coda. Il listener di
management ha otto posti dedicati. Il limite di 1 MiB riguarda ciascuna
risposta upstream. La retention degli esiti e la capacità del pool per
destinazione si configurano separatamente. La memoria complessiva dipende
anche dalla concorrenza e dai tentativi fisici ancora aperti dopo un callback.

Per la modalità volatile esplicita (test, nessun accesso al disco):

```bash
cargo run -p nanofaas-control-plane --locked -- --experimental-in-memory
```

Il flag rifiuta `--catalog-path` e `NANOFAAS_REGISTRY_PATH`; le funzioni
registrate si perdono al riavvio.

La CLI minima si esegue con `cargo run -p nanofaas-cli --locked -- --help`.
Include gestione delle funzioni, invocazione e lettura dello stato; vedere
[comandi, limiti e prove locali](docs/testing/cli-progress.md).

## Build con manifest

Cargo compila il Rust; `xtask` valida la selezione esatta dei moduli e produce
binario e manifest. Richiede sorgenti salvati in un commit, checkout pulito e
una directory di destinazione nuova o vuota.

```bash
cargo run -p xtask --locked -- modules list
cargo run -p xtask --locked -- modules validate --preset core
cargo run -p xtask --locked -- build --preset core --verify --profile release --output artifacts/core
```

Il core non include moduli opzionali. Per selezionare un profilo, usare
`--modules` con l'elenco esatto separato da virgole. `modules validate`
distingue una selezione valida da una già costruibile.
Con `--verify` vengono provati il core e i soli moduli selezionati.
Vedere [struttura, sorgenti e test dei moduli](docs/architecture/selected-modules.md)
e [composizione e prove degli artefatti](docs/testing/composition-progress.md).

La [ricetta Rust del core](recipes/core.yaml) registra profilo e moduli in YAML.
Usare il [plugin Gradle](#cli-selezionata-dalla-ricetta) per verificare
la selezione e assemblare la distribuzione.

```bash
./gradlew validateRecipe -Precipe=recipes/core.yaml
./gradlew assembleRecipe -Precipe=recipes/core.yaml -PrecipeOutput=artifacts/core-edge
```

La [ricetta Kubernetes con autoscaler](recipes/kubernetes-autoscaler.yaml)
compone il provider, l'autoscaler interno e la coda sincrona in un artefatto
release. Il collaudo usa API Kubernetes simulate su loopback. Il provider
carica le credenziali del service account o del contesto selezionato nel
kubeconfig. Esegue un eventuale comando `exec` del contesto quando è la
sorgente selezionata. Un kubeconfig che seleziona il meccanismo legacy
`auth-provider` riceve un errore esplicito all’avvio. Il
[perimetro prodotto Kubernetes](docs/reviews/2026-12-04-kubernetes-product-scope.md)
documenta le modalità effettivamente riscontrate nelle configurazioni del progetto.

La [ricetta P2P](recipes/p2p-discovery.yaml) aggiunge la discovery al core.
Per avviare la membership, imposta `--nanofaas.p2p.enabled=true` e
`--nanofaas.p2p.external-host=<host>`. Per abilitare anche le operazioni
amministrative, imposta `--nanofaas.p2p.admin.enabled=true`.
Con la feature Cargo `p2p-discovery`, le integrazioni Rust ottengono
il client applicativo da `AppState::peer_messaging()` dopo l’avvio.
[Messaggistica P2P](docs/testing/java-test-port/p2p-wire-transport.md#parità-dellapi-applicativa)

Gradle può assemblare anche una distribuzione mista con un control plane Rust.
La [ricetta dimostrativa v3](https://github.com/Nanofaas/nanofaas/blob/main/recipes/local-demo-rust.yaml)
seleziona il server Rust e le funzioni Java Lite e Python. Eseguire i comandi
dalla piattaforma, che risolve i repository tramite la BOM. Per assemblare
le immagini serve Linux con Docker.

```sh
cd "${PLATFORM_REPO:?}"
./gradlew validateRecipe -Precipe=recipes/local-demo-rust.yaml
./gradlew assembleRecipe -Precipe=recipes/local-demo-rust.yaml
```

Per collaudare un plugin locale aggiungere `-PnanofaasPluginDir=/percorso/assoluto`.
Il rapporto di distribuzione registra la provenienza del server e le immagini.

Con un plugin che usa [packaging/Dockerfile.rust](packaging/Dockerfile.rust),
`docker inspect` mostra il CMD riservato `["@/app/launch-args.json"]`. Solo
questo argomento, da solo, fa leggere al server l’array JSON di stringhe
preparato dal plugin. Se la ricetta omette `controlPlane.args`, il plugin
imposta API e management su `0.0.0.0:8080` e `0.0.0.0:8081`. Una lista
esplicita sostituisce entrambi i default. Con `[]` valgono le impostazioni
di avvio del binario, su loopback in assenza di override.

Gli argomenti di `docker run`, ad esempio `--help`, sostituiscono il CMD.
Il server non espande altri percorsi né riferimenti annidati. Con il CMD
riservato, un file mancante o non valido, incluse stringhe con NUL, CR o LF,
blocca l’avvio prima dell’apertura delle porte. Il binario host senza
argomenti e lo script `scripts/package-control-plane-image.sh` restano
indipendenti dal file.

Nel checkout Rust il plugin passa a `xtask` solo i selettori risolti,
il profilo e le opzioni di build. Il parametro `-PnanofaasPluginDir` ha la
precedenza sulla versione pubblicata. I comandi Cargo diretti restano
indipendenti dal JDK.

I [confronti con le implementazioni Java](tools/java-oracles/README.md)
richiedono `JAVA_REPO` per indicare il checkout con i commit di riferimento.
Le prove
EXTERNAL con [Rust, Python, Go, JavaScript, Java Lite e Java Spring invariati](docs/testing/sdk-compatibility-progress.md)
coprono invocazioni HTTP, retry, callback e replay con chiave di idempotenza.

I [timer e profili metrici](docs/reviews/2026-12-03-function-timer-root-review.md) sono accettati: snapshot coerenti, somma D20 a 128 bit e nessuno storico dei campioni. BASIC evita lo stato dettagliato; gli SDK restano invariati.

Il [checkpoint release dei timer](docs/testing/m3-function-timer-release-diagnostic.md) misura **7,17 MiB** per il core e **7,57 MiB** con entrambe le code. Con 64 funzioni inattive, il core BASIC registra una mediana di **5,51 MiB RSS** dopo la registrazione. Sono prove locali di registrazione/scrape, non un limite di memoria sotto carico del port completo.

Il [modulo concurrency-control](docs/testing/m3-concurrency-governor-progress.md)
è accettato: cinque modalità, timer reali, D21/D22, stato associato alla
generazione e chiusura cancellabile. Richiede `forecasting` e almeno una
coda. Nei manifest e nelle selezioni esplicite di `xtask` vanno indicati tutti
e tre i moduli, ad esempio `async-queue,concurrency-control,forecasting`.
Cargo include direttamente `forecasting` come dipendenza della feature
`concurrency-control`. Il preset Rust `java-default` include questa dipendenza
oltre ai moduli predefiniti di Java. Il servizio di previsione si attiva a
runtime con `nanofaas.forecasting.enabled=true`.

Il [release con controller](docs/testing/m3-concurrency-governor-release-diagnostic.md)
occupa **7,63 MiB** (core **7,17 MiB**). Nel diagnostico locale a 64 funzioni e
cinque cicli di registrazione/rimozione, RSS mediano finale circa **6,2 MiB BASIC**
e **11,3 MiB con istogrammi**. Non è una misura del port completo sotto carico.

Il [checkpoint release `46c82bc`](docs/testing/m4-core-release-checkpoint.md) aggiorna le misure: core **7,18 MiB**, code e controller **7,64 MiB**. Il core BASIC osserva **5,58 MiB RSS mediana** dopo 64 registrazioni inattive e uno scrape; la composizione con controller osserva fino a **11,29 MiB** durante gli scrape del protocollo ripetuto. Sono diagnostici locali senza carico di invocazioni. Il [checkpoint `java-default` successivo](docs/testing/composition-progress.md#release-core-e-java-default) include il provider Kubernetes e prova invocazioni su API simulata.

## Kubernetes function isolation

The Kubernetes provider requests the runtime default seccomp profile for
both image validation pods and managed function pods. Test workloads that
need unusual system calls before upgrading. Existing pods keep their
settings until replaced.

Set `NANOFAAS_K8S_APPARMOR=true` on the control plane to also request
the runtime default AppArmor profile. Leave it unset for mixed clusters.
Use Kubernetes 1.31 or newer with AppArmor enabled on every eligible Linux
node before opting in. An explicit profile can prevent pod admission on
unsupported nodes. Verify the pod's `spec.securityContext` after rollout.
These settings do not isolate tenants or change standalone runtimes.
See the [Kubernetes security context guide](https://kubernetes.io/docs/tasks/configure-pod-container/security-context/).
