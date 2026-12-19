# Revisione del porting e copertura

La revisione parte da `cd12984`. L’inventario legge tutti i file
tracciati, inclusi quelli aggiunti, ed esegue controlli di sintassi
e riferimenti per i formati descritti sotto. La revisione manuale
approfondisce i percorsi di prodotto, i confini di ownership e le
fixture a supporto dei cambiamenti. I lotti registrano i rilievi e
le verifiche. La documentazione storica e gli oracoli sono compresi
nell’inventario, con revisione manuale mirata ai contratti in esame.

| Lotto | Percorsi e invarianti sottoposti a revisione |
| --- | --- |
| Protocollo | Otto prove di crate, confronto delle durate con JDK 25 e tipi wire condivisi |
| CLI e distribuzione | Sorgenti CLI, selezione moduli, proiezione delle ricette, provenienza e pubblicazione degli artefatti, errori del packager Linux |
| Core | Registro, catalogo, ammissione HTTP, idempotenza, code, indici scheduler, riserve, trasporto e shutdown |
| Moduli opzionali | Confini Docker, containerd e Kubernetes, refresh dei campioni P2P, lifecycle e interoperabilità del trasporto, forecast Oracle e one-shot V1 |
| Verifiche e documentazione | Inventario, controlli architetturali con fixture, collaudi locali e controlli mirati degli script e degli oracoli |

DeepSeek via Claude Code riceve incarichi circoscritti con effort `xhigh`.
Codex legge sorgenti e patch, controlla ownership e lifecycle e verifica
localmente. I fix con regressione, le semplificazioni e i rinomini interni
sono incrementi separabili. I nomi pubblici e wire seguono i contratti
esistenti. SDK e NanoLab seguono il perimetro della consegna precedente.

## Misura di copertura

Il target è almeno 90% di copertura di riga sul codice Rust del prodotto.
Cargo LLVM Cov 0.9.3 e il componente LLVM della toolchain misurano il
workspace e le composizioni pubbliche Linux x86_64. I manifest vietano
alcune combinazioni di provider, quindi la misura va eseguita su build
legali che insieme esercitano tutti i moduli. Il backend containerd nel
crate esterno al workspace fa parte del prodotto quando è selezionato.

La baseline core si ottiene con:

```sh
cargo llvm-cov --workspace --locked --offline --json --output-path target/coverage-core.json
```

Per le composizioni si parte dai manifest e dalle ricette, con una prova
per ogni percorso che cambia il codice compilato. Le suite usano
`cargo llvm-cov --no-report` in un target pulito e condiviso, seguite
da `cargo llvm-cov report --json`. LLVM calcola numeratore e denominatore
sugli oggetti strumentati e sui profili uniti. Il secondo conteggio
usa le righe `DA` di LCOV come denominatore per il solo codice prodotto.
I due denominatori seguono criteri differenti. Il report LCOV riporta
anche protocollo, CLI, control plane, backend containerd e tooling di
distribuzione separatamente. La descrizione del perimetro distingue il
codice fuori dalle build selezionate dal codice strumentato ma mai percorso.

La misura iniziale del workspace sulla baseline ha eseguito 1.750 test
con 19 ignorati. LLVM ha contato 45.958/52.155 righe strumentate
(88,12%). La CLI risultava a 0/2.304 righe. Le esecuzioni dei figli
con ambiente isolato hanno scritto file di profilo fuori dalla
directory raccolta da Cargo LLVM Cov. Il dato quantifica lo stato
iniziale dello strumento e richiede una nuova misura per l’accettazione.

Dopo aver ereditato il percorso dei profili nei processi figli, il
workspace core ha eseguito 1.752 test e ha coperto 48.133/52.155
righe strumentate (92,29%). La CLI passa a 1.951/2.304 (84,68%).
Nessun file di profilo è rimasto nelle directory dei sorgenti.
Il risultato include percorsi di test inline e non comprende ancora
l’unione delle build opzionali.

I test generici sono avviati con il workspace core. Per le ricette
opzionali si affiancano test di libreria e suite che configurano
i provider della ricetta. La suite core M1 senza provider, per esempio,
incontra un vero client Kubernetes con il preset `java-default` e
richiede un ambiente diverso per la registrazione `DEPLOYMENT`.
Il test core ora indica il nome esatto del contratto in caso di timeout.

Un processo figlio strumentato deve ereditare `LLVM_PROFILE_FILE` anche
quando il test isola la configurazione applicativa con `env_clear()`.
Le prove di copertura devono verificare che esistano profili del processo
figlio prima di attribuirgli linee eseguite. L’iniziale uso di un
`TMPDIR` contenente `..` ha fatto divergere due percorsi confrontati da
una fixture CLI. I comandi locali usano un percorso assoluto canonico.

## Primo fix verificato

Rivisti `crates/protocol/Cargo.toml`, `src/lib.rs`,
`src/java_duration.rs`, `src/java_integer.rs` e
`tests/function_env.rs` nel crate protocollo. Le responsabilità
restano nei tipi wire e nei parser puri. Nessuno stato o lock.

Il parser delle durate sommava le componenti in un ordine diverso
da Java e poteva rappresentare in `i128` una durata fuori dai limiti
Java dopo la normalizzazione della frazione o il cambio di segno.
Il confronto con JDK 25 conferma due esempi rifiutati e due valori
validi estremi. I due test di regressione falliscono sul sorgente
iniziale e passano con il fix. Passano tutti gli otto test del crate,
fmt e Clippy stretto sui suoi target.

La CLI Java chiama direttamente `Duration.parse` per l’intervallo.
Le regressioni di overflow precedenti esistevano nel solo parser Rust.
Il confronto più ampio con JDK 25, su 5.006 input deterministici, ha
trovato 19 divergenze riconducibili a un separatore di tempo minuscolo
senza componenti. La CLI Java originale compilata da `8a681ff4`
invia una GET con `--interval P1Dt` e rifiuta `--interval P1DT`.
La CLI Rust rifiuta entrambe le forme prima di inviare richieste.
[Issue Java #348](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/348).

DeepSeek via Claude Code con effort `xhigh` ha riesaminato il diff
del harness. Ha verificato tutte le chiamate ad ambiente isolato e
la conservazione della semantica dei processi figli. La successiva
semplificazione dei test di lifecycle riusa il server di test
condiviso e ha passato le sette prove più i 40 contratti core.
I 93 test della CLI passano, con due prove esterne lasciate ignorate.

La riscrittura locale della conversione del segno del parser ha
conservato esattamente tutti i 5.006 risultati Rust. Il percorso di
input JSON inline riusa la stringa ricevuta dalla CLI.

## Secondo lotto di revisione

La CLI di gestione passa i segmenti al costruttore URL. Java e Rust
inviavano una DELETE a `/v1/functions/` per `.` e a `/v1/` per `..`.
Il server simulato rispondeva 404 e le due CLI terminavano con codice 0.
Rust ora rifiuta i segmenti che la libreria URL normalizzerebbe prima
della DELETE. La regressione ha riprodotto il falso successo e la suite
CLI corretta passa 94 test. [Issue Java #349](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/349).

DeepSeek ha identificato due inventari uguali dei moduli implementati.
`xtask` e il build script leggono ora lo stesso inventario. Il vincolo
dell’host di `xtask` resta distinto da quello del target Cargo. Il preset
Java valida gli stessi descrittori già letti per selezionarlo. La
revisione ha evitato di introdurre uno stato globale per il parsing
dei descrittori. Passano i test di `xtask` e la build diretta containerd.
La combinazione Kubernetes più Docker viene ancora rifiutata dal build
script con la diagnostica prevista.

La patch DeepSeek per `atomic_file.rs` e `p2p_state_file.rs` riusa
l’apertura esclusiva con permessi privati. Il chiamante continua a
possedere il nome, il retry, la sincronizzazione e la pulizia del
file che ha creato. Passano 4 test sul file P2P e 23 sul catalogo.

La scansione meccanica della baseline ha analizzato 391 file di dati,
script, configurazioni e artefatti. Non ha rilevato errori di sintassi.
Il digest del file WASM corrisponde al manifest e non sono emersi
link relativi mancanti nei documenti Markdown controllati. I 73 test
Python sono passati. Questi controlli integrano la revisione del contenuto
dei singoli lotti.

## Baseline aggregata Linux

Misura sul codice `b5b4f0c`. Con Cargo LLVM Cov 0.9.3 e Rust
1.100.1, le suite seriali su core e sei composizioni hanno completato
9.889 esecuzioni di test, con 90 ignorate. Lo stesso test può essere
eseguito in più composizioni. Il risultato del workspace senza prove
native è 61.677/71.221 righe (86,60%).

La prova con containerd 2.2.2, crun 1.8.1, CNI e SDK Rust originale
ha verificato installazione, dispatch e recupero con daemon riavviato
in uno scope systemd utente. È passata in 97,79 s. Con il profilo di
questa prova il workspace copre 64.880/71.221 righe (91,10%). Il
workspace di trasporto containerd, misurato a parte, copre
2.745/3.126 righe (87,81%). LLVM non ha riportato file in comune tra
i due report. Sul totale disgiunto, **67.625/74.347 righe (90,96%)**.

Per riprodurre la misura, installare `cargo-llvm-cov` e
`llvm-tools-preview`, rendere `protoc` disponibile a Cargo, esportare i
percorsi dei tool descritti nella
[fixture containerd](../../tools/containerd-transport-probe/README.md#riavvio-del-daemon-con-cgroup-delegato)
e usare l’eseguibile dell’SDK originale. BusyBox deve essere statico
e leggibile dal namespace della prova. Per l’host con linker Zig
vale lo [shim già documentato](../architecture/tool-evaluation.md#reproduction-without-private-local-files).

```sh
NANOFAAS_COVERAGE_NATIVE_CONTAINERD=/path/to/containerd \
  sh scripts/measure_rust_coverage.sh target/coverage-review
```

Lo script conserva i totali LLVM in `workspace.json` e
`containerd-transport.json`, che includono i test inline. Esporta anche
i due report LCOV e calcola `product-lines.json`. Questo secondo report
conta ogni coppia file/riga una volta, anche quando Rust include lo stesso
file tramite percorsi relativi diversi. Una riga conta come coperta se è
stata eseguita in almeno una composizione. Le prove native contribuiscono
al target LLVM del workspace cui appartengono.

`product-lines.json` classifica come prodotto i sorgenti Rust sotto
`crates/`, `xtask/` e `tools/containerd-transport-probe/`. Conta a parte
`tests/`, `benches/` e gli item inline riconosciuti da `syn` come esclusivi
del test harness. Distingue gli item condizionati da `test` da quelli che
possono compilare con una feature anche fuori dal test harness. Il report
segnala separatamente le righe fuori dai percorsi selezionati. Un file
prodotto assente o che il parser non riconosce interrompe il conteggio.

La classificazione opera sui sorgenti associati ai profili effettivamente
raccolti. Assume che gli export si riferiscano allo stesso checkout usato
per il conteggio. Le espansioni di macro, il `cfg` sulle singole
espressioni e i file in `src/` importati solo da un altro modulo di test
possono lasciare righe di test nella categoria prodotto. Il conteggio
riguarda le righe presenti in LCOV, con i limiti di questa strumentazione
sui processi terminati bruscamente. SDK, NanoLab, altre piattaforme e
feature private assenti dalla matrice restano fuori.
[Procedura LLVM di merge](https://github.com/taiki-e/cargo-llvm-cov#merge-coverages-generated-under-different-test-conditions).

La nuova scansione informativa di rust-code-analysis 0.0.25 ha
analizzato 149 file Rust del control plane e segnalato 59 nodi
`ERROR` in quattro file. Tra questi figurano attributi `cfg` su
elementi di array accettati dalla toolchain. Il report della
complessità è parziale e non viene usato come criterio di
accettazione.

Il successivo lotto armonizza i nomi interni di `deploy`, unifica
gli override interi del controller preservando il fallback della
CPU e allinea la condizione del lint di rimozione alla presenza
di containerd. Passano i test startup in entrambe le composizioni
con code e Clippy stretto sui target normali del core.

## Terzo lotto di revisione

Ripetuta la misura completa sul sorgente `6b2d895`, con esecuzione
nativa containerd riuscita. Il workspace copre 64.922/71.252 righe
(91,12%), il trasporto 2.745/3.126 (87,81%). I due insiemi di file
sono disgiunti e danno **67.667/74.378 righe (90,98%)**. Le modifiche
successive sono escluse da questo checkpoint.

La suite di configurazione ha riprodotto il rifiuto dell’alias
`NANOFAAS_INVOCATION_ASYNC_ENABLED` nella sola composizione `sync-queue`.
Lo stesso alias viene risolto da Spring 7.1 per la proprietà letta
dallo scheduler Java. Rust ora riconosce l’alias nelle composizioni
che lo possono usare. Passano le prove di precedenza in core,
`sync-queue` e `async-queue`.

La prova Unix gRPC del trasporto verifica selezione della piattaforma
OCI, configurazione del processo, snapshot e manifesto privo di
una piattaforma compatibile. La misura autonoma del trasporto con
la prova raggiunge 2.857/3.126 righe (91,39%). La revisione ha ridotto
la proposta DeepSeek ai passaggi necessari per esercitare l’API.
Altre semplificazioni locali riguardano il parsing delle opzioni
CLI, i nomi degli ID per l’utente OCI e il riuso della finestra
previsionale già utilizzata in produzione.

DeepSeek ha letto `check_callback_metadata_local.py`,
`check_catalog_process_local.py`, `check_async_queue_local.py`,
`check_application_counters_local.py`,
`check_concurrency_control_local.py` e `measure_support.py` in `scripts/`.
La revisione ha confermato il rischio di import da un altro checkout
per gli script che anteponevano `scripts/` relativo alla directory
corrente. Python include già la directory dello script all’avvio
diretto. Sei comandi `--help` passano da una directory contenente
un modulo omonimo che fallirebbe all’import. Il driver di benchmark
ora valida la porta prima di avviare i worker e contabilizza gli
errori durante la creazione della connessione. Entrambe le regressioni
fallivano e ora passano, insieme a tutti i 75 test Python. Il driver
è uno strumento di misura del porting.

## Scheduler e idempotenza

Rivisti `crates/control-plane/src/idempotency.rs`, `scheduler.rs`,
`scheduler_engine.rs`, `scheduler_worker.rs`, `pending_work.rs` e
`generation.rs`, oltre alla fixture `scheduler_index_policy.rs`.
Lo store idempotente riusa il risultato della binding esistente e
non copia l’ID che verrebbe sostituito durante una nuova claim.
L’indice attivo identifica la propria strategia. Il cambio a caldo
continua a sostituire indice ed epoca sotto lo stesso lock. Il criterio
UTF-16 di spareggio è condiviso da ticket, scadenze e ritardi. Due
metodi di estensione vuoti sono stati rimossi e la prova mantiene
la stessa sequenza osservata nell’oracolo Java. Lo store delle
prenotazioni centralizza la rimozione e restituisce il payload al
chiamante, che lo rilascia fuori dal lock. Passano 113 prove mirate
sullo scheduler, 30 sull’idempotenza e 21 sullo store pending.

L’artefatto core `356e74f`, costruito da `xtask`, pesa 7.592.552
byte. Su loopback, un campione di 10 s a 100 invocazioni/s con
concorrenza 16 e upstream simulato da 5 ms ha completato tutte le
1.000 richieste. Picco RSS del solo control plane 6.574.080 byte,
p95 6,78 ms. È un campione breve con metriche soak. I comandi
nella [procedura footprint](m2-core-checkpoint-footprint.md#riproduzione)
valgono anche qui, con ambiente isolato e opzioni
`--smoke --idle-seconds 5 --load-seconds 10 --rate 100 --concurrency 16 --cycles 0`.

Il checkpoint `356e74f` raggiunge **67.748/74.327 righe (91,15%)**.
Il workspace conta 64.891/71.201 righe (91,14%) nelle sette build,
inclusa la prova containerd passata in 96,37 s. Le 9.893 esecuzioni
del workspace prima della prova nativa hanno 90 casi ignorati.
Il trasporto conta 2.857/3.126 righe (91,39%) su sorgenti disgiunti,
con 39 prove riuscite e 2 ignorate. Per un runtime estratto su SSD
la prova richiede anche il `PATH` delle utility CNI e le librerie
condivise di crun. Sono state escluse le tracce dei tentativi di
allestimento con dipendenze mancanti o BusyBox dinamico.

Sul medesimo checkpoint sono passati 2.501 grafi di dipendenza,
11 fixture del controllo dei grafi, 10 regole sui sorgenti e 20
prove del relativo analizzatore. L’analizzatore riporta 8.772
riferimenti irrisolti. La copertura delle regole sorgente resta
quella descritta nei [controlli architetturali](../architecture/tool-evaluation.md).
Clippy con `-D warnings` sui target normali passa. Con `--all-targets`
restano diagnostiche relative a codice P2P e offload incluso nei test.

## Endpoint P2P e ingresso HTTP

DeepSeek ha riesaminato `p2p_endpoint.rs` e `p2p_gossip_rounds.rs`.
La revisione locale ha confermato il disallineamento del limite di
annuncio. Nel sorgente Java `8a681ff4`, `DefaultPeerTransport`
configura e codifica l’endpoint in entrambi i casi. Un annuncio di
4.096 byte appare nell’elenco dei vicini, mentre a 4.097 byte viene
scartato. Rust segnala durante l’avvio l’endpoint che supera il
limite calcolato sul formato UTF-8 effettivo, inclusi ID, incarnazione
e separatori. Passano la regressione e 131 test P2P. [Issue Java #350](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/350).

Rivisti anche framing, wire Java, envelope applicativo e la gestione
locale delle richieste. Il probe del codec Java conserva il timeout
anche mentre attende l’uscita del processo. Su loopback, le dieci prove
di framing e interoperabilità con il codec Java originale su JDK 25 sono
passate, inclusi join in entrambe le direzioni, partenza e guasto.
Il codec Java rigenera la fixture versionata byte per byte.

Nel percorso HTTP `enqueue_async` legge la configurazione immutabile
dallo stato che già possiede. La proposta DeepSeek confinava la copia
profonda alle build con coda. La soluzione verificata la elimina
anche in quelle build. Il confronto del tipo JSON ignora il case ASCII
senza allocare una `String`. Passano le 14 prove API e le suite di
integrazione async (22) e sync (13).

L’eseguibile P2P restituisce exit 1 con la diagnostica precisa oltre
4.096 byte. Passano tutte le sei prove locali del processo P2P.

La lettura limitata restituisce gli header posseduti dalla richiesta
insieme al body. Invoke, enqueue e callback ne riusano i valori e
l’ordine dei valori ripetuti. Le prove confermano la precedenza degli
errori di lettura, i 40 contratti core, gli header ripetuti e le queue
async e sync. La copia dell’intera mappa è stata rimossa dai tre percorsi.

La CLI e il server condividono `FunctionResponse`. La mappa dei
`deploymentObjects` si legge come vuota se assente, come già faceva
la CLI. Il formato di spec della CLI mantiene la gestione dei campi
sconosciuti del lettore Java. Passano 95 prove CLI, 8 del protocollo
e Clippy stretto sui due crate.

Il forwarding ordinario e one-shot condividono il filtro degli
header nell’adattatore HTTP offload. La prova verifica primo valore,
byte originali Latin-1, header di tracing, esclusioni di trasporto
e proprietà degli header interni. Passano le 4 prove locali eager e
pressure con un artefatto composto, 78 prove mirate offload e la suite
di processo one-shot.

## Provider Kubernetes e pool HTTP

Il checkpoint `4402aac` raggiunge **67.786/74.353 righe (91,17%)**.
Il workspace conta 64.929/71.227 righe, incluso il passaggio nativo
containerd. Il trasporto, su file disgiunti, conta 2.857/3.126 righe.
La matrice, la prova nativa e il trasporto contano 9.942 esecuzioni
riuscite e 92 ignorate. Lo stesso test può comparire in più build.

La suite workspace non strumentata aveva contato una richiesta
asincrona di watch nel totale del PATCH del catalogo. Le due fixture
ora tengono aperto il watch e ne attendono l’avvio prima di misurare
tutte le richieste successive. L’asserzione sul precommit resta
integrale. Sono passate 20 prove di lifecycle gestito.

In `kubernetes_exec.rs` Fabric8 e il vecchio Rust si fermavano al
primo file omonimo del `PATH`, anche con permessi 0644. L’oracolo
locale con i JAR verificati conferma il fallback inline nel caso
con il file non eseguibile e la credenziale exec quando il candidato eseguibile
è il primo. Rust continua a cercare se un candidato bare non può
partire. Restano gli argomenti letterali, la precedenza del `PATH`
del processo padre, i messaggi redatti e il fallback se non si avvia
alcun candidato. Passano 47 prove del percorso exec, 37 della
facciata Kubernetes e 9 di Retry-After. [Issue Java #351](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/351).

In `http_pool.rs` i riferimenti e le connessioni condividono la
normalizzazione D14 del destinatario. I riferimenti evitano di
assemblare il target HTTP e la credenziale. `extract_if` trasferisce
la proprietà senza copiare le chiavi. Le destinazioni vengono chiuse
dopo il rilascio dei lock. DeepSeek ha confermato il vincolo di
drenare l’iteratore sotto lock. Passano 58 prove mirate e 25 di
integrazione su configurazione, lifecycle e trasporto.

Rivisti anche `body_buffer.rs`, `caffeine_expiry.rs`, `cpu_quantity.rs`,
`flow_units.rs`, `holt.rs`, `java_text.rs`, `openapi.rs` e
`scaling_observation.rs`. I limiti locali, la proprietà delle
osservazioni e le conversioni già coperte dagli oracoli non hanno
richiesto modifiche in questo lotto.

## Adapter Docker CLI e ownership delle repliche

Rivisti `cli_command.rs`, `cli_container.rs`, `container_cleanup.rs`,
`container_ports.rs`, `container_names.rs`, `container_env.rs`,
`deployment_result.rs` e `container_readiness.rs`. Gli adapter CLI e CNI
usano argomenti, ambiente e stdin del comando esistente. Cleanup, risorse
conservate e ammissione delle repliche hanno responsabilità distinte.
Il lookup dell’inventario Docker/Podman decodifica l’indice di replica
una volta e usa la stessa rappresentazione per il controllo e il
recupero. Il parser delle porte gestisce il risultato vuoto in un solo
punto. Passano 47 prove dell’adapter con runtime simulato.

## Checkpoint Linux sul codice prodotto

Sul sorgente `4aecec5` sono passate 9.974 esecuzioni di test in 103
suite, con 92 ignorate. La matrice ha aggiunto le suite esistenti di
concorrenza, timer e contatori. Le prove native hanno verificato sia
il control plane con riavvio del daemon (97,78 s) sia il trasporto
containerd con assegnazione CNI, esecuzione e rimozione del task
(0,48 s). Il riepilogo LLVM conta 68.059/74.337 righe (91,55%).

Il riepilogo LCOV separato conta **43.324/47.945 righe di prodotto
(90,36%)**. Nel checkpoint precedente `4402aac` lo stesso strumento
conta 43.056/47.978 (89,74%). Una fixture copre il caso reale del
file `xtask/src/modules.rs`, che LLVM può attribuire a un secondo
percorso quando viene incluso dal build script del control plane.

| Componente | Righe coperte | Copertura |
| --- | ---: | ---: |
| Control plane | 39.342/43.387 | 90,68% |
| CLI | 1.912/2.163 | 88,40% |
| Protocollo | 168/179 | 93,85% |
| Trasporto containerd | 1.105/1.300 | 85,00% |
| `xtask` | 797/916 | 87,01% |

## Pubblicazione artefatti e reconcile Kubernetes

In `xtask/src/lib.rs` quattro scrittori sincronizzati hanno riprodotto
l’assenza del binario anche dopo una risposta di pubblicazione riuscita.
I lock di compilazione separano checkout e feature ma non proteggevano
una destinazione comune. `write_artifact` riserva ora la destinazione
con una directory di staging esclusiva, controlla il contenuto dopo
averla acquisita e completa entrambi i file prima dei rename. Solo il
proprietario ripulisce i file aperti dal proprio tentativo. Il percorso
Java confrontato usa il task Gradle `bootJar` per `app.jar`; il
publisher della coppia binario e manifest appartiene al port Rust.
La prova è passata 32 volte dopo la correzione, passano 54 test `xtask`
e Clippy stretto. DeepSeek ha verificato il confine di ownership e
segnalato di riportare il percorso di staging nella diagnostica.

Rivisti `kubernetes_resources.rs`, `kubernetes_resource_manager.rs`
e `kubernetes_provider.rs`. I tre moduli condividono la derivazione del
nome `fn-…`, conservando i nomi già persistiti. Il costruttore del Service
restituisce l’oggetto direttamente. Il recupero fa un solo POST quando il
Service manca oppure dopo DELETE e attesa se deve sostituirlo. Un Service
headless esistente evita la costruzione dell’oggetto e le scritture.
La revisione della patch DeepSeek ha mantenuto questa costruzione lazy.
Sono passate 363 prove Kubernetes, incluse le fixture Java, e 17 prove
catalogo (4 ignorate).

La riesecuzione con lo script versionato su `eb45862` ha completato
9.976 esecuzioni con 92 ignorate. Conta **43.330/47.947 righe di
prodotto (90,37%)** e 68.116/74.383 nel riepilogo LLVM (91,57%).

## Registro, shutdown e packaging

Il test reale del catalogo Rust riproduceva un DELETE 204 su un
record gestito con ID backend `U+00A0`. Compilato con il JDK locale,
`RegisteredFunction.managedDeploymentTarget` Java identifica `U+00A0`
come backend e `U+001C` come vuoto. Il predicato Java condiviso ora
protegge il record in Rust. Il DELETE risponde 503 e conserva il
file byte per byte. Lo stesso predicato sceglie il fallback dei
messaggi di errore. Passano 13 prove del catalogo core e quattro
prove sui marker di rimozione.

La revisione di `Registry` ha eliminato copie intere dei record su
update e remove. L’accounting conta i byte dell’esatta serializzazione
JSON mentre il serializer scrive. Una fixture confronta il totale
con i byte effettivi anche con escape e Unicode. DeepSeek ha suggerito
di conservare tutti i marker, ma le chiamate di recupero pubblicano
il record dopo la conferma del provider e devono togliere il marker
precedente. La patch mantiene i reset già previsti e il marker di
scaling su PATCH. Passano le 41 prove del provider Kubernetes e le
10 di recupero containerd.

In `server.rs` l’arresto condivide la finalizzazione. Il `select!`
restituisce solo il listener ancora da attendere dopo un errore.
Il risultato prioritario si conserva e gli altri owner vengono
comunque attesi. DeepSeek ha verificato il confine del timeout e
l’ordine dei join. Passano 21 prove del core e del lifecycle, sei
prove P2P con la sua composizione e la prova offload composta. Il
ramo di errore del listener è stato controllato nel sorgente.

Il packager Linux Rust ignorava una dipendenza `not found` quando
`ldd` usciva con codice 0. Un ELF sintetico ha riprodotto quel
risultato. La fixture osservava un tentativo di import Docker. Il
packager rifiuta ora la libreria irrisolta prima dell’import. Passano
le tre prove negative con Docker simulato. Il percorso Java usa
la propria immagine JVM e non richiama questo packager.

## Checkpoint successivo e inventario

Su `6beaf04`, la matrice Linux ha completato 9.984 esecuzioni con 92
ignorate e le due prove native containerd. LCOV conta **43.294/47.898
righe di prodotto (90,39%)**. LLVM conta 68.083/74.336 (91,59%).
I 2.501 grafi di dipendenze e le 10 regole sui sorgenti sono passati,
insieme alle relative fixture. Il controllo sorgente segnala ancora
8.789 riferimenti irrisolti nel perimetro descritto dalla documentazione
architetturale. Clippy stretto sui target normali è passato.

L’inventario ha letto e calcolato l’hash di tutti i 1.470 file tracciati
su `6beaf04`. Il controllo AST ha accettato 481 sorgenti Rust e ha
rilevato le due fixture intenzionalmente non valide. Sono validi i
209 file JSON e JSONL, i 113 script Python, i 31 script shell e i
37 file TOML o lock. Sono stati risolti 706 link Markdown relativi e
87 riferimenti letterali da `include_str!` e `include_bytes!`. Questi
controlli leggono il sorgente e i riferimenti senza espandere macro.
Le sei ricette e il preset `java-default` passano `xtask`.

In `capacity.rs`, `queue.rs`, `concurrency_governor.rs`, `resolve.rs`
e `image_user.rs` sono stati rivisti il rilascio del reader prima
della riserva, il lock dei listener, l’annullamento del governor,
il calcolo delle cifre CPU e il risultato dello smontaggio OCI.
DeepSeek ha verificato la cancellazione e i quattro esiti OCI.
Passano 51 prove di coda, controller e default, 13 prove del registro
e 4 di configurazione e utente OCI. La fixture OCI sintetica non
esegue i mount nativi.

Nel lotto one-shot sono stati esaminati `offload_auction_exchange.rs`,
`offload_auction_memory.rs`, `offload_clock_health.rs`,
`offload_epoch_events.rs`, `offload_round_inbox.rs`,
`offload_route_view.rs`, `offload_router.rs` e `offload_routing_plan.rs`.
FIFO, crediti e scadenze hanno owner distinti. Restano le strutture
limitate già usate per i roster e le ricevute. La revisione manuale
degli altri moduli e degli oracoli continua.

## Memoria delle mutazioni del catalogo

La patch DeepSeek modifica la rappresentazione interna del registro.
Una copia candidata mantiene gli stessi `Arc` per i record invariati.
Il test confronta le identità prima e dopo un PATCH identico e poi
verifica che un PATCH effettivo sostituisca il solo record interessato.
La revisione ha evitato copie anche quando generation, scala confermata
o marker di aggiornamento sono già al valore richiesto. Il coordinatore
mantiene le regole esistenti di commit, recovery e pubblicazione.

Sul core release Linux sono state caricate 400 funzioni, ciascuna con
un valore di ambiente da 15.000 byte. Il catalogo iniziale è di
6.068.433 byte. Per ogni avvio si eseguono 24 PATCH persistenti,
verificando risposta e catalogo scritto. Tre prove alternate per
binario misurano il massimo RSS del kernel e la latenza su loopback.

| Core release | Eseguibile | Picco RSS mediano | PATCH mediano |
| --- | ---: | ---: | ---: |
| `6beaf04` | 7.597.608 byte | 55,13 MiB | 117,22 ms |
| Candidato con condivisione dei record | 7.580.728 byte | 36,24 MiB | 117,02 ms |

Il picco RSS mediano scende del 34,3% in questo carico sintetico.
La prova misura mutazioni seriali persistenti del core su questo host.
Il comando usa due binari release compilati con le stesse impostazioni.

```sh
python3 scripts/measure_catalog_mutations.py /path/to/baseline/nanofaas-control-plane /path/to/candidate/nanofaas-control-plane
```

Passano il test di isolamento, 17 prove core di catalogo e PATCH
(3 ignorate), 41 del provider Kubernetes e 10 del recupero containerd.
Passano anche Clippy stretto sui target normali e 75 test Python.
Un passaggio JDK 25 ha analizzato la sintassi dei 173 file Java
tracciati del port. I confronti comportamentali Java usano le fixture
specifiche dei rispettivi lotti.

La build candidata misurata proviene dal sorgente `8e829cf`.

## Costo del pool ordinario

`managed_replica_pool` condivide un solo mutex tra provider e lease.
La sequenza degli endpoint mantiene l’ordine di round-robin. Ogni slot
contiene presenza, readiness, drenaggio e conteggio. Le lease ancora
aperte mantengono lo slot quando la replica esce dal gruppo. Il rilascio
legge la presenza nello slot e registra nello stesso lock l’istante in
cui finisce l’ultima lease. I 18 test mirati includono rimozione e
rientro, readiness tra acquisizione e dispatch, concorrenza e scadenza
con orologio fermo.

Il microbenchmark Rust locale ripete 100.000 cicli di acquisizione,
dispatch e rilascio e 150 aggiornamenti di membership per versione e
configurazione. Alterna l’ordine in sette prove. Ogni ciclo verifica che
il dispatch sia ammesso. Si confrontano i sorgenti del pool di `49d79b8`
e di questo lotto con la stessa compilazione `rustc -O`.

| Endpoint | Ciclo mediano prima | Ciclo mediano dopo | Aggiornamento mediano prima | Aggiornamento mediano dopo |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 286 ns | 220 ns | 290 ns | 128 ns |
| 16 | 331 ns | 232 ns | 3.716 ns | 1.544 ns |
| 512 | 818 ns | 235 ns | 141.571 ns | 56.958 ns |
| 2.048 | 2.290 ns | 238 ns | 659.271 ns | 233.594 ns |

La prova usa il pool in isolamento, in un thread e senza I/O di rete.
Le misure descrivono il costo interno, con gli stessi nomi e lo stesso
ordine ad ogni aggiornamento. La prova non misura il throughput di un
provider o la RAM del server.

```sh
bench=$(mktemp -d)
trap 'rm -rf -- "$bench"' EXIT
pool=crates/control-plane/src/managed_replica_pool.rs
git show "49d79b8:$pool" > "$bench/before.rs"
cp "$pool" "$bench/after.rs"
cp tools/probes/compare_managed_pool.rs "$bench/compare.rs"
rustc --edition 2024 -O "$bench/compare.rs" -o "$bench/compare"
"$bench/compare"
```

## Checkpoint Linux `49d79b8`

La matrice di `scripts/measure_rust_coverage.sh` ha registrato 9.991
esecuzioni riuscite e 92 ignorate in 103 risultati di suite. Sono passate
entrambe le prove con containerd 2.2.2 e crun 1.8.1. La prova del control
plane con CNI e SDK Rust originale ha impiegato 104,82 s e quella del
trasporto separato 0,43 s.

Il conteggio per righe LCOV attribuisce al prodotto **43.336/47.932
(90,41%)**. I report LLVM dei due workspace contano complessivamente
**68.166/74.413 (91,61%)**, includendo percorsi di test compilati. Il
checkpoint è il commit pubblicato `49d79b8cd4f8574fb709621db7930f98f74bef3b`.
I cambiamenti successivi richiedono la propria misura.

## Forecasting, autoscaler e one-shot V1

Rivisti i percorsi Oracle, i modelli e le osservazioni di forecasting, il
calcolo e il worker dell’autoscaler, le fasi del coordinatore one-shot,
lo scambio READY, l’attuatore e il passaggio fra epoche. Rivisti anche il
pool ordinario, la readiness dei container, il recupero containerd e le
ricevute CNI. La pulizia P2P ha riguardato il parsing dell’endpoint,
l’ammissione dei metadati e la coda delle ritrasmissioni.

- Due upload Oracle potevano associare alla prima risposta la revisione
  di un secondo upload. Rust risponde usando la stessa istantanea
  immutabile che ha appena installato. Il probe concorrente Java esegue
  lo store originale e riproduce l’interleaving della response.
  [Issue Java #352](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/352).
- Un record ripristinato con minimo superiore al massimo arrestava
  l’intero worker Rust. La prova di processo usa due Deployment già
  pronti su API Kubernetes locale simulata e verifica che la funzione
  valida continui a pubblicare le metriche. Java intercetta già il
  fallimento del calcolo per singola funzione. Passano 21 prove sulle
  formule e 17 prove di processo del catalogo, con quattro ignorate.
- Nel one-shot V1 il tempo ancora disponibile veniva misurato da
  prima del congelamento degli input. La regressione locale passa da
  `Expired` a una scadenza a 140 ms, di cui 40 ancora disponibili
  dopo il congelamento. Il budget resta misurato dall’avvio monotono.
  Il probe sul coordinatore Java originale conferma la stessa
  scadenza anticipata. [Issue Java #353](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/353).

DeepSeek ha implementato la pubblicazione Oracle, la correzione
dell’origine V1 e parti della pulizia del solver e del pool. La revisione
ha completato la proprietà di dispatch e rilascio del pool, verificato
l’ordine di selezione e gli stati di drenaggio. Ha confrontato i comportamenti Java. Le tre
semplificazioni P2P sono state applicate dopo che il relativo incarico
DeepSeek ha raggiunto il timeout.

Nella ricetta Docker one-shot pubblica passano 1.396 prove di libreria,
con 11 ignorate, e una prova di processo sulle route. Passano anche
le sei prove di processo nella composizione P2P dedicata, Clippy stretto
del workspace sui target normali e 75 test Python. Le dieci regole
sorgente passano nel perimetro documentato. Il grafo Cargo normal/build
del core esclude le dipendenze Kubernetes.

## Checkpoint Linux `ed16d6a`

La matrice completa ha contato **43.356/47.936 righe di prodotto
(90,45%)** e **68.241/74.477 righe LLVM (91,63%)**. Sono riuscite
9.999 esecuzioni, con 92 ignorate in 103 risultati di suite. Le due
prove native containerd hanno richiesto 96,50 s per il control plane
e 0,79 s per il trasporto. La prova Kubernetes sul catalogo del
candidato ha passato 17 casi, con quattro ignorati. I 18 casi mirati
sul pool passano anche con il provider containerd compilato.

## Pool HTTP e documenti OCI

Il pool HTTP ha un solo ramo di ammissione alla coda. Dentro lo stesso
lock, i socket scaduti conservano la precedenza e la presenza di una
scansione o di waiter precedenti esclude l’ammissione diretta. Passano
58 test di libreria con uno ignorato e 17 prove di processo di
trasporto e lifecycle.

Il decoder containerd consuma ciascun buffer OCI e restituisce
indice, manifest e configurazione come valori posseduti. Il buffer
di un documento è rilasciato prima della richiesta successiva. Il
provider limita ciascun documento a 1 MiB. Questo vincolo descrive
la durata dei buffer applicativi e non misura il picco RSS. Passano
39 prove del workspace di trasporto, con due prove native ignorate
nella suite ordinaria, e Clippy stretto su tutti i suoi target.
Il collaudo con containerd locale passa per manifest diretto e
indice multiarch e verifica lo snapshot overlayfs.

Nell’inventario aggiornato sono stati letti 1.475 file tracciati su
`40f92ce`, con 710 link Markdown relativi e 87 inclusioni letterali
Rust risolte. Passano 209 file JSON e JSONL, 114 sorgenti Python,
31 script shell e 37 file TOML o lock. Le dieci regole sorgente e
le fixture di architettura passano. Le metriche consultive di
complessità identificano un limite del parser su quattro file validi
che usano `cfg`. Il report registra 59 nodi di errore e omette la
classifica per l’analisi incompleta.

## CLI e revisione del trasporto nativo per file

La revisione della CLI ha coperto gli argomenti e gli esiti in `main`,
la risoluzione della configurazione, i limiti di input, la lettura delle
specifiche, il client e la scoperta delle capacità. Sono stati esaminati
anche build locale, test delle funzioni, aggiornamento e repliche,
interrogazione delle esecuzioni e configurazione a caldo. L’ordine di
sostituzione di una funzione conserva i controlli di identità e i casi
di errore con esito della registrazione incerto.

DeepSeek ha individuato il caso della CLI invocata senza `HOME`.
Prima della correzione Rust terminava con codice 70 senza chiamare
l’endpoint esplicito. La prova locale con un server loopback riceve
ora `GET /v1/functions` e la CLI termina con codice 0. La libreria
standard Rust ricava la home del conto locale come il
`ConfigStore` Java originale, verificato con JDK 25 e `HOME` assente.
La CLI passa 95 prove, con due ignorate, e Clippy stretto su tutti
i target del crate.

Il formato del file di configurazione a caldo usa la presenza di
`expectedRevision` per distinguere l’involucro dalla mappa di valori.
L’originale Java applica la stessa distinzione. Il polling con
intervallo zero segue l’intervallo esplicito usato dal comando Java.

Sono stati riesaminati i dodici sorgenti della libreria di trasporto,
compreso il binario diagnostico. Il chiamante possiede identità,
serializzazione e compensazione delle mutazioni. Il daemon possiede
task, snapshot, lease e metadati. I file relativi a contenuto, immagine,
utente, OCI e CNI traducono osservazioni o input confinati. La
supervisione ha verificato che `stop_owned` tratti `NotFound` anche
dopo il segnale di escalation. Il timeout della configurazione è
un limite per RPC. Il probe diagnostico legge i task in sequenza
senza moltiplicare le richieste concorrenti.

## Ultimo passaggio su provider, P2P e distribuzione

Nel client Kubernetes il trasporto nativo resta di proprietà del client
condiviso. Il mutex asincrono serializza i refresh e la generazione
consente ai chiamanti concorrenti di riusare l’header pubblicato. Il
controllo del timeout per tentativo comprende il refresh; i watch
conservano lo streaming e la segnalazione del relist è circoscritta
alla registrazione EndpointSlice. L’executor consegna lo stdout al
parser e affida la terminazione e il reap al proprietario del
processo figlio, preservando gli esiti exec concordati con Java.
La revisione ha usato i test di refresh, retry, watch, exec e lifecycle
del provider. Il riesame supplementare di DeepSeek su questo lotto è
scaduto senza risposta. Le modifiche precedenti di DeepSeek al percorso
exec e retry erano già state esaminate e provate separatamente.

Nel P2P il task di membership è l’unico autore di appartenenza e
partecipazione. Il trasporto possiede l’ascolto e limita la coda dei
frame; il proprietario dei campioni assegna un’epoca a ogni raccolta.
Una raccolta conclusa dopo un cambio di stato può pubblicare solo
se l’epoca è ancora quella corrente. Questo controllo è distinto
dalla validazione dei frame e dalla scadenza delle richieste pendenti.

In distribuzione `xtask` possiede selezione, artefatti Cargo e
provenienza. Il packager Linux verifica la copia privata del binario
prima di parlare con Docker e pubblica il proprio output completo
con una rinomina senza sovrascrittura. La fixture rifiuta un hash
errato e una libreria irrisolta, conserva una destinazione preesistente
e verifica che Docker non sia invocato in quei casi.

Sul codice `70b4fa4` passano 2.501 grafi normal/build, 11 prove del
controllo dei grafi, dieci regole sorgente con 20 prove dell’analizzatore,
Clippy stretto sui target normali, sei ricette, il preset `java-default`
e 75 test Python. Il core esclude le dipendenze Kubernetes. Le regole
sorgente hanno zero diagnostiche fatali; l’analizzatore segnala 8.799
riferimenti irrisolti. I limiti per macro, codice generato e
`cfg(test)` sono nelle [regole sorgente](../architecture/source-rules.md).

L’inventario rigenerato a `70b4fa4` legge 1.475 file, verifica la
sintassi di 37 file TOML o lock, 209 JSON o JSONL, 31 shell e
114 Python e calcola un SHA-256 per ciascun file. Il precedente
controllo Rust distingueva le due fixture volutamente non valide.

## Accettazione della matrice Linux

Sorgenti verificati a `70b4fa4bc0837d1e3ef16c330e6d237d27f7e133`.
Il comando `sh scripts/measure_rust_coverage.sh target/coverage`
ha concluso con 9.999 esecuzioni riuscite, zero fallite e 92
ignorate in 103 risultati di suite. Due prove hanno usato containerd
2.2.2 locale con crun e CNI. La prova del control plane con l’SDK
Rust originale è durata 95,98 s. La prova nativa separata del
trasporto ha impiegato 0,52 s. Il confronto Git con il riferimento
Java conferma che la directory `sdks` è invariata.

LCOV deduplicato conta **43.352/47.928 righe di prodotto
(90,45%)**. Il totale LLVM include le righe dei test strumentati
e conta **68.231/74.469 (91,62%)**. Il 90% è un obiettivo
aggregato delle righe di prodotto per le composizioni Linux descritte
nella procedura. I valori per componente esplicitano la distribuzione
della copertura.

| Componente | Righe coperte | Copertura |
| --- | ---: | ---: |
| Control plane | 39.355/43.370 | 90,74% |
| Protocollo | 168/179 | 93,85% |
| CLI | 1.912/2.163 | 88,40% |
| Trasporto containerd | 1.104/1.295 | 85,25% |
| Distribuzione `xtask` | 813/921 | 88,27% |

Clippy stretto sui target normali è passato. I 17 avvisi del
profilo stretto con `--all-targets` rimangono descritti nel
[debito architetturale](../architecture/debt.md). La misura di
complessità resta consultiva e segnala i limiti del suo parser.

## Misura locale del core release

Build pulita Linux x86_64 di `70b4fa4`, preset `core` e profilo
`release`. L’eseguibile pesa **7.583.000 byte**, con SHA-256
`833bc4fbcecc57d6ea06594a70b6923e8def33e17169ba58e17417d1f8583d86`.
Il manifest conferma zero moduli richiesti ed effettivi.

Su loopback, dopo le compilazioni, lo smoke test ha completato
1.000 richieste su 1.000 offerte a 100 invocazioni/s, concorrenza 16,
input e output JSON da 1 KiB e upstream con 5 ms di ritardo.
Il picco RSS del solo control plane, misurato con `VmHWM`, è
**6.496.256 byte** e il p95 lato driver è **6,62 ms**. Un campione
precedente, durante le compilazioni, ha inviato e completato
998 invocazioni ed è stato classificato inconcludente per il
ritmo offerto. Il campione accettato è breve, con catalogo
volatile e metriche soak su host di sviluppo. Le misure di
catalogo persistente sono riportate nel lotto dedicato.

Da un checkout pulito della revisione misurata:

```sh
cargo run -p xtask --locked --offline -- build \
  --preset core --profile release --output target/review-core
env -i "PATH=$PATH" "HOME=$HOME" LC_ALL=C python3 scripts/measure_local.py \
  --binary target/review-core/nanofaas-control-plane \
  --manifest target/review-core/artifact-manifest.json \
  --output target/review-core-smoke --smoke --idle-seconds 5 \
  --load-seconds 10 --rate 100 --concurrency 16 --cycles 0
```
