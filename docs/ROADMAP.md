# Milestone del porting Rust

La [verifica delle sette issue di parità con Java](testing/2026-12-14-java-parity.md)
riassume i difetti riprodotti, i casi già risolti e le differenze residue.

Il [report di accettazione locale](testing/port-acceptance.md) raccoglie i binari, le prove finali e i limiti concordati. La roadmap conserva le evidenze dei singoli incrementi. [Design](superpowers/specs/2026-12-01-rust-port-design.md).

Il [report sul completamento HTTP warm](testing/warm-http-completion.md)
documenta il confronto con Java #371, l’upgrade con un runtime legacy
e la prova del watchdog one-shot.

## Organizzazione del control plane

La [mappa delle responsabilità](architecture/source-rules.md#source-ownership)
descrive le directory Rust e le eccezioni verificate in CI.
La [verifica dei package](testing/control-plane-packages.md) documenta il confronto con la base.

## Estensioni dei moduli

I [descrittori e le estensioni CLI](testing/cli-recipes.md#proprietà-dei-moduli)
vivono con il modulo che li fornisce. Il controllo architetturale verifica i
13 descrittori e confronta le estensioni con le feature Cargo della CLI.

## CLI per ricetta

[Verifica del 12 dicembre](testing/cli-recipes.md) delle sette estensioni
pubbliche, dei due modi di build e delle richieste HTTP rispetto a Java #377.
Resta distinta la verifica del ciclo completo con repliche gestite attraverso
i nuovi comandi.

## Supervisione architetturale dal 2026-12-04

Ogni incremento segue il [contratto architetturale](architecture/README.md):
responsabilità, direzione delle dipendenze, ownership e lifecycle sono criteri di
accettazione insieme alla compatibilità e ai test. L'adozione dei controlli è
[tracciata separatamente](superpowers/plans/2026-12-04-architecture-assurance.md);
le metriche partono come baseline informative. Il [registro dei rilievi](architecture/debt.md)
distingue il blocco del bootstrap dalle semplificazioni rinviabili, senza aprire
una riscrittura generale. SDK invariati e verifiche di esecuzione locali.

## Priorità Kubernetes riviste dopo il riscontro utente

Il [riesame del perimetro](reviews/2026-12-04-kubernetes-product-scope.md)
distingue l'uso dimostrato in NanoFaaS dalle capacità ereditate da Fabric8.
Il provider pubblico usa il percorso `exec` già revisionato. Il
[collaudo del binario release](testing/composition-progress.md#credenziali-kubernetes-nel-binario-pubblico)
ha verificato l’uso della credenziale prodotta dal comando e il rifiuto
esplicito di `auth-provider`. D32/D33 rimandano alle correzioni OIDC
registrate in Java. Il supporto legacy resta fuori dal perimetro verificato per questa consegna.

## Provider Kubernetes opzionale

La [release locale verificata](testing/m4-kubernetes-release-preview.md)
compone `k8s-deployment-provider` e passa il ciclo di vita dal binario
con API Kubernetes simulata su loopback. Sono esercitati catalogo persistente
e volatile, dispatch su replica scoperta, repliche dalla CLI, cancellazione
parziale e ripristino. Il binario è di 17,08 MiB e il picco RSS resta sotto
14 MiB nello scenario breve provato. Le combinazioni di feature sono controllate
nel [piano attivo del provider](superpowers/plans/2026-12-04-managed-provider-integration.md).
La validazione immagini e l’autoscaler opzionale sono esercitati dal binario
su loopback. L’inventario immagini è verificato nei test in attesa del
collector P2P. [Prove con autoscaler e coda sincrona](testing/m4-kubernetes-release-preview.md#release-con-autoscaler-e-coda-sincrona)

## Anteprima Docker

Il [profilo Docker per funzioni ordinarie e one-shot su rete nominata](superpowers/plans/2026-12-04-local-container-providers.md)
è disponibile con Cargo e `xtask` su Unix. Le prove locali del binario con Engine
simulato esercitano registrazione, scaling, dispatch, cancellazione e recupero
del catalogo. Il PATCH del timeout riprende un aggiornamento parziale anche
dopo un riavvio e conserva le repliche già aggiornate. [Issue Java #316](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/316)

La release misurata pesa 9,11 MiB. Il picco RSS del control plane è stato
8,97 MiB nelle 20 invocazioni seriali della prova locale. [Misura e riproduzione](testing/m4-docker-release-preview.md)

Le funzioni senza rete nominata usano una porta pubblicata sull’indirizzo
`nanofaas.container-local.bind-host`, con default `127.0.0.1`. Il binario
usa lo stesso lifecycle per funzioni ordinarie e one-shot. Il ripristino
verifica l’indirizzo riportato dall’Engine prima di adottare una replica.
[Prova di regressione Java #309](../tools/java-oracles/docker-host-binding/README.md)

Il binario accetta anche un eseguibile Docker compatibile tramite
`runtime-adapter`. La CLI pubblica la porta sull’indirizzo configurato e
condivide il lifecycle con Engine. Il catalogo registra l’adattatore delle
nuove funzioni CLI. Per recuperare un catalogo Java via CLI bisogna prima
identificare l’adattatore proprietario. Il test locale copre anche il
rifiuto con catalogo privo di adattatore o con adattatore diverso.
[Configurazione e prova sul binario](superpowers/plans/2026-12-04-local-container-providers.md#docker-cli-process-fixture)

Il riavvio e il riuso della stessa replica per una funzione ordinaria sono
verificati con Docker Engine su rete nominata e con le CLI Docker e Podman
su loopback. Engine e le due CLI passano anche la prova one-shot con
l’SDK Rust originale, inclusi rilascio fisico e riuso dopo il riavvio.
[Prove Engine, Docker CLI e Podman](testing/m4-docker-release-preview.md#prova-locale-con-docker-engine-reale)

Le durate di readiness e di polling di `nanofaas.container-local` devono
essere positive e rientrare nel limite di `i64::MAX` nanosecondi.
La configurazione di avvio rifiuta i valori oltre il limite.

## Candidato containerd

Il worktree di revisione verifica con containerd e crun reali l’avvio
dall’immagine, l’utente OCI, la verifica della proprietà e il rilascio
del task e degli artefatti. La prova con cgroup delegato riavvia il daemon
e conferma che la replica conserva PID e raggiungibilità HTTP. Il
lifecycle CNI del control plane recupera dal record durevole la
configurazione di ADD e libera l’indirizzo anche dopo una modifica dei
file CNI. La fixture integrata avvia il task nel namespace preparato
da Rust e verifica la richiesta HTTP verso il registry. La composizione
privata verifica registrazione, invocazione e cancellazione ripetibile
dalle API con l’SDK Rust originale. La prova rilegge i dati della replica
dal catalogo dopo il riavvio del daemon e dopo aver ricreato lo stato del
control plane. Due record per la stessa replica bloccano l’avvio prima delle
operazioni sul daemon. La composizione privata sostituisce una replica
ferma o assente e riprende una sostituzione interrotta. Recupera e usa
per il dispatch ordinario due repliche pronte registrate nel catalogo.
La registrazione crea il numero di repliche richiesto e pubblica il
deployment dopo la readiness. La DELETE rimuove più repliche e conserva
le identità necessarie per riprendere una pulizia parziale dopo il
riavvio. Il recupero ricrea gli indici mancanti o un task assente e
mantiene PID e identità delle repliche sane. La prova nativa copre anche
la ripresa di uno shrink interrotto, inclusa la riduzione a zero. Il PUT
ordinario scala a caldo preservando la generazione e le repliche sane,
anche durante il drain e con retry dopo un errore CNI. Il GET ordinario
riporta le repliche ancora tracciate e verifica quali sono pronte,
anche mentre lo scaling attende una lease. La composizione dei test
registra una replica one-shot dell’SDK originale tramite il router.
Pubblica lo slot dopo aver verificato l’incarnazione inattiva e salvato
l’identità nel catalogo. Il singolo osservatore del provider riapre gli
slot con la ricevuta esatta e viene chiuso con il control plane.
Al riavvio del control plane, la composizione dei test riadotta l’intero
insieme one-shot pubblicato se ogni task di proprietà ha un’incarnazione
inattiva verificata. Un task vivo privo di prova resta intatto e la
funzione resta indisponibile. L’avvio del provider ordinario nel binario
privato è stato verificato su containerd reale. Nella composizione dei
test, il DELETE one-shot attende il drain prima di salvare l’intento di
pulizia. La pulizia può quindi riprendere dopo un arresto. Il PUT
esplicito può aggiungere repliche one-shot a una funzione disponibile.
Le lease dei superstiti restano nei loro slot mentre si verifica e
salva il nuovo gruppo. La riduzione attende solo le repliche in
uscita prima di salvare il nuovo conteggio. A zero conserva la
registrazione e la ricarica al riavvio. La composizione dei test può
registrare una funzione direttamente a zero con il daemon assente
e riattivarla con un PUT sia a caldo sia dopo il riavvio. Il recupero
di una transizione interrotta verifica lo stato SDK di ogni task vivo
prima di sostituire o rimuovere repliche. Conserva l’identità e il PID
dei superstiti. Anche il binario Linux compilato con `containerd-backend`
esegue il ciclo one-shot quando la funzione lo richiede. La prova a
processo separato verifica ricevute SDK, PID dopo riavvio e inventario
vuoto dopo DELETE. La ricetta Linux `recipes/containerd.yaml`
assembla questo binario con il solo modulo pubblico
`containerd-deployment-provider`.
[Piano e prove di accettazione del coordinatore](superpowers/plans/2026-12-04-local-container-providers.md#native-runtime-progress-and-remaining-lifecycle).
[Revisione e prove native](reviews/2026-12-04-containerd-adapter-first-review.md) ·
[Issue Java #341](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/341)

Le durate di readiness, polling, disponibilità, arresto e timeout CNI di
`nanofaas.containerd` rispettano lo stesso limite all’avvio.

## Stato e responsabilità

Codex: architettura, prioritizzazione, accettazione delle consegne e aggiornamento della baseline. DeepSeek via Claude Code: analisi e implementazione degli incarichi, effort `xhigh`. Completate ricognizione e revisione del design. Inventario di 40 contratti accettato dopo correzioni e verifica indipendente; 33 test del validatore passati. Toolchain locale installata e verificata. Registry/bootstrap, dispatch HTTP e lifecycle Rust verificati con 65 test, incluso il runner dei 40 contratti. CLI minima integrata e verificata con 56 test, inclusa la catena CLI/server/upstream. Composizione e manifest verificati. M1 accettata sulla [baseline assoluta](testing/footprint-m1-baseline.md): core 6,97 MiB, picco RSS mediano 9,10 MiB, otto drain a zero; confronto nominale inconclusivo per uno slot perso dal driver.

| Milestone | Stato | Consegna | Evidenza necessaria per chiuderla |
|---|---|---|---|
| M0 — Contratti e design | completata | Design revisionato, baseline, 40 fixture e ambiente locale | 33 test del validatore passati; hash dei file e blob Git verificati; toolchain compilazione/link/esecuzione verificata |
| M1 — Fattibilità e prima slice | accettata con limite di misura documentato | Core EXTERNAL, CLI minima, prime misure | Server EXTERNAL, lifecycle/capacità e CLI verificati; composizione verificata, baseline assoluta accettata; nominale inconclusivo |
| M2 — Core completo | API/LOCAL, callback, retry, idempotenza, catalogo, HTTP e pool accettati. [Release core e prova breve](testing/composition-progress.md#release-core-e-java-default) aggiornate. | Core compatibile e risorse controllate con profilo edge esplicito | [Stress keyed/retry e profilo edge verificati](testing/composition-progress.md#stress-locale-del-core-release). Misura nominale inconclusiva per uno slot tardivo del generatore |
| M3 — Queue e controllo carico | Code, cambio scheduler a caldo, timer/profili e concurrency-control a cinque modalità verificati. Autoscaler provato su [Docker e Podman reali](testing/m4-docker-release-preview.md#autoscaler-con-container-reali) e con API Kubernetes simulate. | Code async/sync, scheduler, autoscaler e controllo concorrenza | [Prove e limiti della coda sincrona](testing/m3-sync-queue-progress.md) e [della coda asincrona](testing/m3-async-queue-progress.md) |
| M4 — Provider deployment | Docker e containerd assemblati e provati con runtime locali. `java-default` include Kubernetes e passa il [ciclo gestito contro API simulate](testing/composition-progress.md#release-core-e-java-default). | Container locale, Kubernetes e containerd | [Failure recovery su API Kubernetes simulate](testing/m4-kubernetes-release-preview.md) e prove native per Docker, Podman e containerd. I residui OIDC sono tracciati nel [perimetro prodotto](reviews/2026-12-04-kubernetes-product-scope.md). |
| M5 — Moduli restanti e CLI | [One-shot V1/V2](testing/one-shot-offload-actuation.md#scheduler-v1-nella-composizione-pubblica), runtime-config, P2P, forecasting/WASM, metadata e [deploy da store locale](reviews/2026-12-05-local-deploy-candidate.md) verificati nelle rispettive composizioni. | Moduli pubblici, configurazione, metriche e CLI | [CLI release con 92 test](testing/cli-progress.md#verifica-della-cli-in-release) e [ricostruzione integrata](testing/composition-progress.md#ricostruzione-delle-tre-release-dal-candidato) verificate |
| M6 — Distribuzione e accettazione | Preset `core` e `java-default`, [ricetta Docker one-shot](../recipes/docker-one-shot.yaml), [conversione di quattro ricette Java e bundle locale](testing/composition-progress.md#bundle-locale-local-demo) e [sei runtime SDK](testing/sdk-compatibility-progress.md) verificati localmente. | Ricette Rust, OpenAPI composto, packaging e verifica finale | [Accettazione locale delle sette build](testing/port-acceptance.md). Misura nominale eseguita, inconclusiva per uno slot del generatore. [Integrazione NanoLab](testing/composition-progress.md#nanolab-inputs-for-the-m6-distribution-milestone) rinviata su decisione dell’utente. |

Il [piano operativo M2](superpowers/plans/2026-12-01-core-completion.md) prepara le consegne successive; M1 e i nuovi contratti sono accettati. [M2 Task 2a](testing/callback-progress.md) è verificata; [Task 2b](testing/retry-progress.md) è accettato insieme alle verifiche integrate Task 2c. L'[idempotenza Task 3b](testing/idempotency-progress.md) è accettata dopo revisione indipendente; lo [storage del catalogo Task 4a](testing/catalog-progress.md) e l'integrazione registry/API/startup Task 4b sono accettati dopo revisione indipendente e prove di riavvio. Il [dispatch LOCAL Task 5a](testing/local-progress.md) è accettato dopo revisione indipendente. La [compatibilità HTTP Task 5b1](testing/http-compatibility-progress.md) è accettata: byte degli header, binding Spring e metadati cold start. I [charset D12 di Task 5b2](testing/text-charset-progress.md) sono accettati dopo revisione indipendente e confronto con i 4.503 casi dell’oracolo Netty; i [venti input di configurazione Task 5b3a](testing/configuration-progress.md) sono accettati dopo revisione indipendente (388 test workspace e integrazioni CLI/TLS/SDK). I cinque input di durata Task 5b3b sono accettati dopo revisione indipendente (412 test workspace, integrazioni CLI/TLS/SDK e confronto con oracoli Java). La condivisione delle risposte Task 5c1 è accettata (422 test workspace e prove locali con lettori lenti); il caso di un risultato da 8 MiB condiviso tra dodici client è sceso da 126,9 a 38,1 MiB RSS debug, senza certificare il footprint release completo. Il rate limiter Task 5b3c1 è accettato dopo 445 test workspace e integrazioni CLI/TLS/SDK ([revisione](reviews/2026-12-02-rate-limiter.md)). La condivisione delle letture terminali dello stato Task 5c2a è accettata dopo 451 test workspace e integrazioni CLI/TLS/SDK: la prova GET debug con dodici lettori è scesa da 126,25 a 37,79 MiB RSS ([evidenza](testing/status-delivery-diagnostic.json)). L’isolamento management Task 5c2b è accettato: 453 test workspace e prova con 1.024 connessioni API, health disponibile ([evidenza](testing/management-capacity-progress.md)). Il cap dei lettori fisici Task 5b3c2 è accettato per il dispatcher diretto dopo 464 test workspace e integrazioni CLI/TLS/SDK: conta il proprietario di base e ogni tentativo fisico per esecuzione, rifiuta al limite con `INPUT_CAPACITY_EXHAUSTED` warm senza contattare l’upstream, e limita i lettori, non la memoria aggregata ([avanzamento](testing/configuration-progress.md)). Restano in M2 i residui di configurazione, la valutazione dei limiti esistenti per l’edge e la misura conclusiva. Buffer e condivisione delle risposte hanno evidenze dedicate sotto. Provider DEPLOYMENT resta in M4.

M1 dipende da M0. M2 completa la base prima delle integrazioni M3–M5; i provider possono essere affrontati separatamente una volta stabile il lifecycle. M6 consolida tooling e misura avviati da M1, non li introduce alla fine. Ogni provider e modulo ha un'accettazione autonoma dentro la sua milestone.

Il [sottopiano code/scheduler](superpowers/plans/2026-12-02-queue-scheduler.md) avanza sulle
fondazioni indipendenti mentre M2 resta aperta. Gli [indici M3-1](testing/m3-index-progress.md)
sono stati accettati inizialmente dopo 191 test della libreria e confronto con 26 casi Java reali.
Le successive fondazioni sono ora usate dall’incremento async-queue accettato,
con i limiti e le prove riportati sotto. Concurrency-control è ora accettato; autoscaler
resta da integrare con i provider in M4. Il pool HTTP è ora accettato; residui di
configurazione, valutazione dei limiti edge e misura completa del core restano in M2.

## Composizione pubblica e lavoro residuo

L’inventario `xtask` contiene i tredici moduli della baseline Java.
Su Linux, tutti e tredici i moduli sono selezionabili nelle ricette Rust.
La composizione rispetta i requisiti e l’esclusione reciproca dei provider. Questa tabella indica la possibilità
di assemblare un artefatto e il limite delle prove associate.

| Moduli | Disponibilità nelle ricette | Evidenza e limite |
|---|---|---|
| `async-queue`, `sync-queue`, `concurrency-control` | Sì. `concurrency-control` richiede `forecasting` e almeno una coda | [Code, scheduler e controllo del carico](#accettazione-sync-queue-e-composizione-asyncsync) |
| `autoscaler` | Sì, con almeno una coda | [Ciclo Kubernetes e scale-to-zero su API simulata locale](testing/m4-kubernetes-release-preview.md#release-con-autoscaler-e-coda-sincrona) |
| `build-metadata`, `runtime-config` | Sì | [Metadati della build](testing/composition-progress.md) e [runtime-config e cambio a caldo](#configurazione-a-caldo) |
| `forecasting`, `forecasting-wasm` | Sì, WASM richiede `forecasting` | [Release locale e cambio provider a caldo](testing/forecasting-wasm-release.md) |
| `container-deployment-provider` | Sì, alternativo a Kubernetes | [Engine, Docker CLI e Podman reali](testing/m4-docker-release-preview.md) |
| `k8s-deployment-provider` | Sì, alternativo al provider locale | [Binario con API simulata su loopback](testing/m4-kubernetes-release-preview.md) |
| `containerd-deployment-provider` | Sì su Linux, alternativo a Docker e Kubernetes | [Ricetta e lifecycle nativo con CNI e SDK originale](reviews/2026-12-04-containerd-adapter-first-review.md#ricetta-containerd-su-linux) |
| `offload` | Sì. One-shot si compone con Docker, `forecasting` e `p2p-discovery` | [Prove V1 manuale e schedulato, inoltro V1/V2 e ricetta Docker](testing/one-shot-offload-actuation.md#scheduler-v1-nella-composizione-pubblica) |
| `p2p-discovery` | Sì | [Ricetta P2P](../recipes/p2p-discovery.yaml), membership, persistenza e nove operazioni OpenAPI. Il [confronto con un seed Java](../tools/java-oracles/p2p-membership/README.md#local-binary-membership-preview) usa il runtime condiviso dalla ricetta. |

I preset `core` e `java-default` sono stati assemblati in release.
`java-default` seleziona l’offload ordinario con Kubernetes e passa il
[test di processo con API simulate](testing/composition-progress.md#release-core-e-java-default).
Il controllo di selezione rifiuta l’accoppiata Docker e Kubernetes.

L’[anteprima privata `ALWAYS`](testing/one-shot-offload-actuation.md#offload-ordinario)
passa l’inoltro su due binari, il replay della chiave e il divieto del
secondo hop. La stessa anteprima verifica `DEPTH` e `EST_WAIT` con una
replica locale occupata. I parametri globali ordinari sono verificati
sul binario con una destinazione di riserva e due interruttori distinti. Per il P2P,
la [prova locale a due processi](../tools/java-oracles/p2p-membership/README.md#neighbor-limits-from-startup-configuration)
verifica il limite massimo di vicini impostato all’avvio nel roster.
Le prove native V1 e V2 includono il percorso one-shot della composizione
pubblica e il [bundle Docker autonomo](testing/composition-progress.md#bundle-locale-docker-one-shot)
è verificato. L’integrazione con il consumer NanoLab è rinviata oltre questa consegna.

```sh
cargo run --locked --offline -p xtask -- modules validate --preset core
cargo run --locked --offline -p xtask -- modules validate --preset java-default
cargo run --locked --offline -p xtask -- modules validate --modules container-deployment-provider,k8s-deployment-provider
```

## Matrice iniziale di copertura

La matrice registra l’inventario iniziale. I risultati dei lotti completati sono nella [revisione del porting](testing/quality-review.md) e nella [composizione pubblica](#composizione-pubblica-e-lavoro-residuo). Le fonti Java si riferiscono al commit fissato nel design.

| Area | Riferimenti | Verifica prevista | Milestone |
|---|---|---|---|
| API e default registrazione | `openapi/core.yaml`, `FunctionResponseContractTest.java`, `FunctionSpecResolver.java` | Fixture richieste/risposte, enum, null/omissioni, unknown fields, default | M1–M2 |
| Dispatch EXTERNAL | `ExternalDispatcherTest.java`, `ExternalDispatcherTimeoutTest.java` | Upstream loopback reale: JSON, testo, binario, marker, errori, deadline | M1–M2 |
| Attesa e cancellazione | `WaiterTimeoutHttpContractTest.java`, `DispatchLifecycleAndCancellationTest.java` | 408 del waiter senza cancellare la condivisione, drain e callback tardive | M1–M2 |
| Idempotenza e archiviazione | `IdempotentRetentionContractTest.java`, `IdempotencyKeyLifetimeTest.java`, `IdempotencyKeyBudgetTest.java` | Singolo dispatch, 409 busy, 410 dopo evizione, budget separati | M2 |
| Catalogo | `FunctionRegistryPersistenceTest.java`, `FunctionCatalogMutationContractTest.java` | Restart, write failure, recupero, rollback e pending removal | M2, M4 |
| Capacità e memoria | `InvocationQuotaLifecycleIntegrationTest.java`, `GenerationLifecycleTest.java` | Contatori a zero dopo drain, byte limitati, abuso dei body, race | M1 minimo, M2 completo |
| LOCAL e callback | `LocalDispatcher.java`, route internal complete in `InvocationController.java` | Identity dell’input, epoch attempt, duplicati e callback fuori ordine | M2 |
| SDK invariati | `sdks/runtime-contract/`, `functions/contract-tests/` | Corpus e processi runtime disponibili; hash sorgenti SDK invariati | M2, M6 |
| Moduli e OpenAPI | `platform/modules/*/module.properties`, frammenti OpenAPI | Selezione esatta, conflitti, requisiti, endpoint presenti/assenti | M1 tooling, M3–M6 |
| Scheduler | `SchedulerSwitchContractGateTest.java`, `CapacitySignalWakesTheEngineTest.java` | Switching manuale, deadline, strategie, fairness e drain | M3 |
| Backend | `platform/modules/*deployment-provider/` | Fake API + runtime locale se disponibile, creazione/rimozione parziale | M4 |
| CLI | `clients/cli/`, `docs/nanofaas-cli.md` | Comandi, output, exit code, precedenze e errori contro processo reale | M1 minimo, M5 completo |
| Ricette e report | `docs/recipes.md`, `tools/build-tests/`, plugin separato | Validazione, conversione esplicita, path safety, assembly senza push | M6 |
| Configurazione e osservabilità | `application.yml`, `docs/observability.md`, `sdks/runtime-contract/logging-schema.json` | Mapping chiavi/metriche, porte/probe, cardinalità, correlazione | M1 minimo, M5 completo |

L'inventario iniziale raggruppa le aree; prima di assegnare un'area si espandono i casi in fixture e comandi concreti. Non è ancora una matrice esaustiva di ogni endpoint o proprietà.

## Regole di avanzamento

- Ogni incarico ha un solo obiettivo verificabile. Nessun TODO o stub viene contato come funzionalità completata.
- I test mancanti per toolchain o runtime indisponibili sono marcati `non eseguito`, mai `pass`.
- Le stime si rivedono dopo M1; niente calendario fittizio per un porting ancora non misurato.
- I budget numerici vengono definiti dopo la prima baseline Rust. Una misura fuori attesa richiede analisi e decisione, non ottimizzazione illimitata.
- Il protocollo di memoria è presente dalla prima slice; perdita e accumulo illimitato sono difetti anche se una prova breve resta sotto 64 MiB.
- Prima di M4, esaminare la modifica upstream Fabric8 segnalata dall'utente. Il backend Kubernetes non trascina il client Kubernetes nella build core.
- Prima di M6, verificare gli input effettivamente richiesti da NanoLab e dal plugin esterno, senza modificarli incidentalmente.

## Registro decisioni

| ID | Decisione di Codex | Motivazione / quando rivederla |
|---|---|---|
| D01 | Porting incrementale per contratti | Misura e verifica prima di estendere il sistema |
| D02 | SDK e repository Java in sola lettura | Compatibilità verificabile, indipendenza dal lavoro upstream |
| D03 | Cargo, core predefinito senza moduli, selezione esatta validata | Evitare dipendenze inutili e moduli impliciti |
| D04 | Poche crate iniziali; nessun generatore di router | Ridurre complessità senza impedire l'isolamento futuro |
| D05 | Gradle conservato per componenti Java; ricette Rust esplicite | Non fingere equivalenze JVM/GraalVM/Rust |
| D06 | Numeri footprint esplorativi; budget dopo M1 | Recepita la richiesta di non irrigidirsi su obiettivi irrealistici |
| D07 | Tutte le prove locali, nessuna VM | Vincolo utente; inferenza DeepSeek remota non è testing applicativo |
| D08 | Profili `compat` ed `edge` dichiarati | Ridurre limiti senza cambiare silenziosamente la semantica |
| D09 | DeepSeek xhigh, review e accettazione Codex | Collaborazione richiesta, verifica indipendente |
| D10 | Nomi degli header nel JSON di risposta in minuscolo | Approvato dall'utente il 2026-12-01: client HTTP standard, valori invariati; differenza esplicita rispetto al casing originale Java, SDK invariati |
| D11 | Identità della chiave come coppia funzione/chiave | Corregge le collisioni della concatenazione Java con `:`; scostamento documentato nel contratto e verificato con funzioni distinte |
| D12 | Sette charset per i corpi `text/plain` EXTERNAL | Approvato dall’utente il 2026-12-01: UTF-8, US-ASCII, ISO-8859-1, UTF-16/LE/BE e windows-1252; gli altri producono errore esplicito. [Decisione e prove](reviews/2026-12-01-text-charset-scope.md); Task 5b2 implementato e accettato il 2026-12-01 dopo verifica indipendente contro l’oracolo Netty ([avanzamento](testing/text-charset-progress.md)) |
| D13 | Validazione dei quattro default funzione all’avvio | Approvata dall’utente il 2026-12-02: timeout/concurrency/queueSize ≥ 1, maxRetries ≥ 0; errore con il nome della proprietà. Default validi e SDK invariati; [decisione](reviews/2026-12-02-function-default-validation.md). Implementazione accettata: 545 test workspace, prove locali CLI/TLS/SDK e 28 casi Binder Java; [evidenza](testing/function-defaults-progress.md) |

Le decisioni si aggiornano qui con motivo e impatto; un cambio pubblico sostanziale viene riportato all'utente prima di implementarlo.


Task 5c2c: crescita e rilascio del buffer di ingresso verificati con 470 test
workspace e integrazioni CLI/TLS/SDK. Il confronto locale prima/dopo non mostra
una riduzione RSS significativa; non chiude il budget aggregato. Vedere
[prove e limiti](testing/ingress-buffer-progress.md).


Task 5b4: validazione di nomi/ID blank e ordine di conversione degli header
accettati dopo 478 test workspace e integrazioni CLI/TLS/SDK. Oracolo reale
Hibernate su 15 casi Unicode; il caso combinato body vuoto/header malformato
resta un limite esplicito ([revisione](reviews/2026-12-02-invocation-method-validation.md)).


Task 5c2d: il limite API esistente è ora configurabile con
`--max-api-connections`, default invariato e probe separati. Verificato con
480 test workspace; [evidenza e limite del test di riavvio](testing/management-capacity-progress.md).
La preparazione dei contratti M3 procede senza dichiarare chiusi i residui M2.

La [misura intermedia M2](testing/m2-core-checkpoint-footprint.md) del core `8e63f8c` rileva 7,60 MiB di eseguibile e 6,70 MiB di picco RSS nel protocollo breve. È un controllo diagnostico, non la chiusura M2 o una nuova misura nominale.

Per il pool HTTP è scelto il [pool proprietario su Hyper/Rustls](reviews/2026-12-02-outbound-http-pool-options.md), con driver posseduto direttamente e senza task separati per connessione. Il [piano](superpowers/plans/2026-12-02-outbound-http-pool.md) separa trasporto, lifecycle e configurazione; gli otto input restano rifiutati finché i relativi effetti non sono implementati.

La [fondazione privata del pool HTTP](testing/http-pool-foundation-progress.md) è accettata dopo 19 test specifici e 210 test di libreria, con tre regressioni corrette in revisione. TLS e politiche complete precedono il cambio del dispatcher pubblico; M2 resta aperta.

Pool TLS privato accettato: 211 test di libreria, cinque casi TLS locali e chiusura
del socket verificata durante la vita del processo. [Prove e limiti](testing/http-pool-tls-progress.md).
Restano politiche di scadenza, manutenzione e integrazione nel dispatch di produzione.

Pool privato: anche scadenza, durata massima e riuso FIFO accettati dopo review
([evidenza](testing/http-pool-expiry-progress.md)); manutenzione e integrazione restano aperte.
La crescita del buffer upstream ora rispetta la capacità richiesta configurata
([Task 5c2e](testing/response-buffer-progress.md)), senza dichiarare chiusi i budget aggregati.

I [default configurabili Task 5b3d](testing/function-defaults-progress.md) sono accettati:
31 proprietà canoniche mappate, rifiuto all’avvio dei valori invalidi secondo D13,
precedenza dei campi espliciti e persistenza delle specifiche già risolte.

La [manutenzione del pool HTTP Slice 2c](testing/http-pool-maintenance-progress.md)
è accettata come codice solo test: scansioni indipendenti, rimozione per host/porta
e shutdown del worker senza riferimenti circolari. La revisione ha riprodotto e
corretto una violazione FIFO durante una scansione concorrente; 42 test del pool
e 237 della libreria passati. Restano integrazione nel dispatcher, riferimenti
del catalogo, metriche e otto proprietà canoniche. Nessuna nuova misura di footprint.

La [Slice 3a del pool in produzione](testing/http-pool-transport-progress.md) è
accettata dopo revisione: 567 test workspace, SDK Rust/Python invariati, CLI,
HTTPS e due prove dei timeout TLS con chiusura del socket prima dell’arresto.
Il timeout del chiamante resta invariato; corretto un errore nello shutdown per
cancellazioni intenzionali. I precedenti componenti privati sono ora integrati
nel dispatch. Restano riferimenti registro/catalogo, metriche aggregate e otto
proprietà canoniche; nessuna nuova misura di footprint e M2 ancora aperta.

D14 approvata dall’utente: i riferimenti del pool riusano il parser Rust
HTTP/HTTPS e la sua normalizzazione; URI di altri protocolli non trattengono
connessioni. Registrazione e SDK restano invariati.
[Decisione e differenze rispetto a Java](reviews/2026-12-02-endpoint-reference-parsing.md).

Nuova [misura breve del core 53ab66a](testing/m2-http-transport-footprint.md):
7,05 MiB di eseguibile, 5,28 MiB di picco RSS, 40 richieste completate senza
errori e due drain a zero. Protocollo smoke, nessun modulo opzionale;
non è chiusura M2 né misura nominale del port completo.

La [Slice 3b del pool](testing/http-pool-lifecycle-progress.md) è accettata:
riferimenti registry/catalogo con parser D14, ritiro all’ultimo riferimento e
cinque metriche nei profili basic/soak. Verifica indipendente: 580 test workspace,
riavvio del catalogo, clippy/fmt/inventario e 262 hash SDK invariati. Gli otto
parametri canonici sono stati completati nella successiva Slice 4, descritta sotto.

La [diagnostica degli errori in retry](testing/retry-retention-diagnostic.md)
misura il dato da conservare: dodici errori da 8 MiB richiedono 96 MiB di solo testo.
Il rilascio dopo callback è verificato; i limiti edge devono dimensionare insieme
payload e concorrenza. Nessuna nuova politica di rifiuto è stata introdotta.

La [configurazione del pool Slice 4](testing/http-pool-configuration-progress.md)
è accettata: 39 proprietà canoniche ora supportate. Verifica indipendente con
597 test workspace, 82 casi Binder riprodotti tramite processo Rust,
clippy/fmt/inventario e SDK invariati. Sono conclusi trasporto, lifecycle,
metriche e configurazione del pool; restano i budget aggregati, il profilo edge
e la misura completa M2.

La [condivisione degli errori trattenuti per retry](testing/retry-answer-sharing-progress.md)
è accettata dopo revisione indipendente: 602 test workspace, verifiche statiche
e integrazioni locali SDK. Elimina una copia anticipata; non riduce il volume
dei messaggi distinti né chiude i budget aggregati di M2.

D15: l’utente ha scelto di [mantenere i limiti esistenti](reviews/2026-12-02-physical-dispatch-limit.md).
Il limite globale opzionale ai dispatch fisici non verrà implementato ora.
L’accumulo documentato dopo callback resta un limite noto da riportare nelle
misure edge; non equivale a una garanzia sulla memoria aggregata.

### Opzione futura: payload asincroni su disco

L’utente propone di valutare, se emergessero problemi di memoria, il salvataggio
su disco dei dati delle chiamate asincrone per liberare RAM. È un’opzione futura,
non una funzionalità da implementare ora né una sostituzione della decisione D15.
Possibile ambito: payload in attesa e risultati trattenuti, con soli riferimenti
e metadati essenziali in memoria e caricamento al dispatch o alla lettura.
I buffer dei trasporti già in corso restano un problema distinto.

Prima di adottarla: misurare il beneficio sui carichi reali e definire cap su
spazio disco e letture concorrenti, gestione disco pieno/errori I/O, pulizia e
TTL, atomicità e recupero dopo crash, latenza e scritture sulla flash. Il semplice
trasferimento dei payload non implica automaticamente una coda durevole o
garanzie di esecuzione dopo riavvio: quelle semantiche andranno decise a parte.

La [fondazione privata della capacità M3](testing/m3-capacity-progress.md) è
accettata dopo 27 test specifici e 284 test di libreria verificati indipendentemente.
La revisione ha corretto una race di configurazione e verificato il rilascio delle
vecchie generazioni; i due difetti Java riprodotti sono segnalati nelle issue
[#288](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/288) e
[#289](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/289). I moduli queue restano da integrare.

Il [deposito pending M3](testing/m3-pending-work-progress.md) è accettato come
fondazione privata: 21 test specifici, 305 di libreria e confronto automatico
con 16 osservazioni Java. Prenotazioni conservate durante claim/submit, payload
restituiti senza copie e nomi rimossi a conteggio zero. Motore e API code restano aperti.


D16: l’utente conferma il cambio manuale dello scheduler a caldo anche in Rust.
L’alternativa con scelta solo all’avvio è stata valutata e respinta dopo aver
verificato il suo uso nello scenario NanoLab dedicato. Il controllo interno
resta M3, la superficie HTTP runtime-config resta M5; entrambe le strategie
rimangono nel perimetro ([decisione](reviews/2026-12-02-startup-only-scheduler.md)).

Il [motore privato M3 Task 3a2](testing/m3-engine-pass-progress.md) è accettato
dopo revisione indipendente: 693 test workspace passati, nessun fallimento,
Clippy/fmt/inventario e 262 file SDK invariati. Cinque regressioni indipendenti
hanno riprodotto e verificato le correzioni di scadenze e pulizia dei panic.
È ancora codice solo per test. Il worker è stato completato nel successivo
incremento 3a3; cambio a caldo (3a4) e integrazione delle invocazioni in coda
(3b) restano da realizzare.

Il [worker privato M3 Task 3a3](testing/m3-engine-worker-progress.md) è accettato:
718 test workspace passati e 262 file SDK invariati. La chiusura controlla soltanto
il task posseduto, anche dopo cancellazione e riavvio. Due timeout intermittenti
di readiness nei test del catalogo restano documentati, con causa non accertata;
le riesecuzioni mirata e completa sono passate. Prossimo incremento: cambio a
caldo dello scheduler (3a4), poi integrazione reale delle code (3b).

Il [cambio scheduler a caldo M3 Task 3a4](testing/m3-engine-switch-progress.md) è accettato
come componente privato compilato solo nei test: 24 prove di switching e 742 test workspace
passati, zero fallimenti, tre esclusi preesistenti. La revisione indipendente ha corretto
due difetti nella distruzione degli osservatori. D16 mantiene il cambio a caldo;
l’integrazione del motore nel server e l’endpoint runtime-config restano da realizzare.

I [residui NotBlank del core](testing/notblank-residue-progress.md) sono corretti e accettati:
registrazione, catalogo e callback condividono il controllo Java, senza modificare gli SDK.
751 test workspace passati e verifiche locali HTTPS/CLI/SDK completate; il confronto del
predicato copre tutti i caratteri Unicode validi. Questa correzione rimuove un rischio di
validazione incoerente prima dell’integrazione della capacità M3, senza chiudere M2.

L’[allocazione condivisa delle identità M3 Task 3b1](testing/m3-generation-ids-progress.md)
è accettata dopo 760 test workspace e verifiche locali HTTPS/CLI/SDK. Registro e base di
capacità usano un unico contatore controllato; le copie temporanee del catalogo non
duplicano il contatore. Non è ancora l’integrazione della capacità nel server.
D17 è risolta: si mantiene il primo dispatch per nome come Java e il retry per identità
logica. L’integrazione e la pulizia delle voci senza proprietario sono in corso secondo
il [piano della capacità di produzione](superpowers/plans/2026-12-02-production-capacity.md).

La [capacità di produzione M3 Task 3b2](testing/m3-production-capacity-progress.md)
è accettata dopo 768 test workspace e prove locali HTTPS, SDK, CLI e catalogo.
Un solo registro sostituisce il precedente contatore di concorrenza; D17 mantiene
primo dispatch per nome e retry per identità logica. La revisione ha corretto una
notifica sotto lock e rimosso due adattatori superflui. Gli SDK sono invariati.
Prossimo incremento: ownership degli input in coda e integrazione del motore.


D18 approvata dall’utente: se il retain dell’input impedisce la preparazione di un retry,
concludere con l’errore precedente invece di lasciare un’esecuzione accodata senza lavoro.
Difetto Java riprodotto sui componenti e segnalato come [#293](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/293);
[proposta e limiti della prova](reviews/2026-12-02-retry-input-preparation.md).
Nessun nuovo limite, nessun cambiamento SDK; D18 è stata poi verificata nelle prove HTTP
dell’incremento async-queue `ce33c35`, comprese le callback prima del drain fisico.


Il [composer OpenAPI di build](testing/m3-openapi-composition-progress.md) è accettato:
un solo documento incorporato per selezione dei moduli, overlay verificati contro nove
osservazioni del plugin originale, 15 test locali dopo revisione indipendente. I documenti
core e build-metadata restano identici byte per byte; nessuna dipendenza runtime aggiunta.
È un prerequisito della coda asincrona, non la consegna del modulo. D18 è approvata; prosegue l’integrazione asincrona.


M3: il primo incremento **async-queue HTTP/ownership** è accettato il 2026-12-03
dopo revisione indipendente: 779 test core, 718 async, 14 di composizione, 11 prove
su processo, 99 controlli di configurazione e integrazioni SDK/TLS/catalogo/CLI.
SDK invariati; nessuna dipendenza aggiunta. Il core mantiene la coda disabilitata.
Vedere [avanzamento e residui](testing/m3-async-queue-progress.md) e
[prove](testing/m3-async-queue-verification.json). Le metriche per funzione/percorso sono accettate nell’incremento seguente;
Task 4 resta aperto per la parità osservabile restante; sync-queue, autoscaler e concurrency-control restano consegne
successive. M2/M3 non sono dichiarate concluse.


M3: le **metriche della coda per funzione e percorso** sono accettate dopo
[revisione indipendente](reviews/2026-12-03-queue-admission-metrics-root-review.md):
779 test core, 736 async, 744 async+metadati, sette prove di processo sulle metriche,
undici regressioni della coda e integrazioni SDK. Nessuna nuova dipendenza o quota.
[Prove e limiti](testing/m3-queue-admission-metrics-verification.json).
Contatori aggregati, tempi/istogrammi e profilo ADVANCED restano espliciti residui;
prosegue Task 5, sync-queue con selezione e cambio dello scheduler già richiesti.


Il **componente estimatore sincrono** è accettato sul commit `e09b132` dopo
verifica indipendente: 440 test della libreria core e 458 della libreria async,
Clippy e formattazione, dieci osservazioni Java su epoch/clamping e una prova
concorrente con 20.000 campioni. D19 autorizza le identità complete dei bucket
per correggere il difetto Java #294. Queste prove riguardano il componente,
non l’ammissione HTTP o il consumo RSS del modulo. Vedere la
[revisione](reviews/2026-12-03-sync-estimator-root-review.md) e le
[evidenze](testing/m3-sync-estimator-verification.json).
L’[integrazione sync-queue](superpowers/plans/2026-12-03-sync-queue-integration.md)
è in implementazione e revisione: non è ancora accettata.


## Accettazione sync-queue e composizione async/sync

Il sorgente `a786103` integra la coda sincrona sullo stesso engine, con D19,
retry/deadline, lifecycle e filtro delle metriche BASIC/SOAK. La revisione ha
corretto campionamento anticipato, cleanup dopo DELETE cancellato e ordinamento
delle eccezioni; una correzione solo nei test evita il riuso interno delle porte.
[Revisione e limiti](reviews/2026-12-03-sync-queue-root-review.md).

La matrice indipendente passa: core 803, async 761, sync 738, entrambe 785 test;
CLI reale, composizione metadata/OpenAPI, Clippy, processi e SDK invariati.
[Conteggi e hash](testing/m3-sync-queue-verification.json). Entrambi i release
passano dieci contratti di processo e le prove SDK/TLS; con entrambi i moduli
l'eseguibile è 7,51 MiB. La [diagnostica breve](testing/m3-sync-queue-release-diagnostic.md)
riporta tre checkpoint RSS, non un picco o il footprint completo. Restano aperti
contatori aggregati/timer, autoscaler e concurrency-control; runtime-config HTTP
è in M5. Non viene eliminato il cambio a caldo privato dello scheduler.

L’incremento [contatori applicativi](reviews/2026-12-03-application-counter-root-review.md)
è accettato: cinque contatori anche nel core e tre esiti lazy del cambio scheduler,
celle fisse nel lifecycle esistente. Matrice core/async/sync/combinate, 33 prove
HTTP su processi separati e SDK invariati. Esiti success/error/cold/warm, timer,
ADVANCED e residui di osservabilità core restano aperti; M3 non è chiusa.

Sono accettati anche i [quattro contatori di esito](reviews/2026-12-03-outcome-counter-root-review.md):
success/error/cold/warm, generazione protetta, callback e scadenze senza doppio
conteggio. Verifica indipendente: 42 scenari outcome e 33 precedenti contatori
su processi separati, matrice completa e SDK invariati. Timer, ADVANCED e residui
di osservabilità core restano la consegna successiva; M3 resta aperta.

D20 è [approvata e integrata nei timer](reviews/2026-12-03-timer-sum-overflow.md):
somme dei timer Rust a 128 bit per non riprodurre l’overflow con cambio di segno
di Java ([issue #295](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/295)). La verifica dei timer e del
[residuo di metriche core](superpowers/plans/2026-12-03-core-workload-observability.md)
è completata nei checkpoint successivi.

M3: il [residuo dei contatori generici nel core](reviews/2026-12-03-core-path-counter-root-review.md)
è accettato: sei celle fisse e hook diretti/replay, senza nuovi moduli o dipendenze.
La revisione ha corretto il piano iniziale: i gauge workload esistono soltanto
con il binder dello scheduler, quindi restano esclusi dal core senza code.
Matrice core/async/sync/entrambe: 827/783/761/809 test passati; 25 nuovi casi
HTTP, 75 precedenti sui contatori, controlli code/TLS/SDK e 262 file SDK invariati.
[Prove](testing/m3-core-path-counter-verification.json). Timer, ADVANCED,
profile-info, autoscaler e concurrency-control restano aperti; M3 non è chiusa.

Decisioni approvate esplicitamente il 2026-12-03 e ora verificate nei rispettivi incrementi: **D20** somme dei timer in u128 ([decisione](reviews/2026-12-03-timer-sum-overflow.md));
**D21** modalità del controller omessa/null interpretata come FIXED;
**D22** minimo BUDGETED/SOJOURN limitato al tetto della funzione
([decisioni e prove](reviews/2026-12-03-controller-invalid-config.md)).
Nessun nuovo rifiuto API o riscrittura della configurazione salvata; SDK invariati.
La nuova conferma D19 ribadisce una correzione già integrata e accettata.

I [calcoli privati di concorrenza](reviews/2026-12-03-concurrency-calculation-root-review.md) sono accettati come fondazione compilata solo nei test: statico/adattivo, intervalli, previsione e allocatore. Questa fondazione è ora integrata nel modulo opzionale completo, verificato nel checkpoint seguente.

I [timer/profili M3](reviews/2026-12-03-function-timer-root-review.md) sono accettati dopo verifica indipendente: BASIC/ADVANCED/SOAK, durata dello switching, D20 e snapshot per il futuro governor. Gli owner metrici vengono liberati alla rimozione senza attendere i trasporti; resta distinta la capacità fisica. D21/D22 sono ora applicate e verificate nell’integrazione concurrency-control.

Il [checkpoint release timer](testing/m3-function-timer-release-diagnostic.md) è accettato sul commit `4b58f47`: core 7,17 MiB, entrambe le code 7,57 MiB; tre processi per profilo con 64 funzioni inattive. Nessuna certificazione di carico, limite globale di RAM o completamento M3.

M3: [concurrency-control](testing/m3-concurrency-governor-progress.md) accettato
con FIXED/STATIC/ADAPTIVE/BUDGETED/SOJOURN, D21/D22 e ownership per generazione.
Sette composizioni verificate, 45 prove HTTP del controller e 68 regressioni dei
timer; nessuna nuova dipendenza o modifica SDK. M3 resta aperta per autoscaler,
da integrare con provider reali. Dopo le prove, pull Java autorizzato a
`8a681ff4`; novità TLS/token/Fabric8 e timeout runtime da valutare esplicitamente
per M4, senza riscrivere la baseline degli oracoli precedenti.

Il [checkpoint release controller](testing/m3-concurrency-governor-release-diagnostic.md)
è accettato su `766810a`: core 7,17 MiB, entrambe le code con controller 7,63 MiB.
Nove processi e 45 cicli a 64 funzioni inattive, metriche/catalogo rimossi a ogni
ciclo; RSS finale mediano 6,2 MiB BASIC, circa 11,3 MiB con istogrammi.
Nessuna certificazione di carico o completamento M3/M4.

**D23 approvata:** il provider Kubernetes dovrà tentare tutte le rimozioni
possedute e mantenere la funzione in rimozione pendente quando la pulizia è
incompleta: HTTP 409 `FUNCTION_REMOVAL_PENDING`, invocazioni e modifiche
bloccate, nuovo DELETE per completarla. La [decisione e riproduzione Java
#298](reviews/2026-12-03-kubernetes-partial-deprovision.md) sono pubblicate;
il comportamento Rust deve ancora essere implementato e verificato in M4,
compreso il recupero al riavvio. SDK invariati.

M4: accettato come riferimento l'[oracolo originale dei builder Kubernetes](reviews/2026-12-03-kubernetes-builders-root-review.md):
59 osservazioni, 15 classi Java inalterate, due riesecuzioni indipendenti del
revisore. Corretto il formato della fixture per conservare l'ordine dell'env;
il percorso Rust CLI/catalogo deve ancora preservarlo. Nessuna dichiarazione
di implementazione del provider o verifica su cluster.

M4: accettata la [conservazione dell'ordine dell'ambiente funzione](reviews/2026-12-03-function-environment-order.md)
attraverso API, CLI e catalogo/riavvio. Tipo condiviso `IndexMap` e feature
standard nella sola CLI; il parser precedente è conservato. Workspace,
core isolato, code/controller e SDK verificati indipendentemente. È una
preparazione del provider, senza nuova capacità DEPLOYMENT o misura di footprint.

M4: accettata la [fondazione privata dei builder Kubernetes](reviews/2026-12-03-kubernetes-resource-builders-rust.md), compilata solo nei test: 59 osservazioni Java con un gap di binding esplicito, 783 test core passati / 1 ignorato, nessuna dipendenza Kubernetes nel grafo normale. Provider HTTP/watch/lifecycle e D23 restano da implementare; nessuna capacità pubblica nuova.

M4: [chiuso il gap degli elementi nulli in imagePullSecrets](reviews/2026-12-03-null-image-pull-secrets.md): 59 input Java esatti nei builder, conservazione API/CLI/catalogo/riavvio, workspace899 e core786 test passati. SDK e dipendenze invariati. Nessun provider pubblico o completamento D23 implicito.

M4/D23: accettata la [primitiva privata di rimozione HTTP Kubernetes](reviews/2026-12-03-kubernetes-removal-http.md): dieci scenari locali, tentativo di tutte le DELETE, errori conservati e retry idempotente; core796 test passati / 1 ignorato. Dipendenze client ancora di solo test. Stato pendente, API409 e integrazione catalogo/provider restano aperti. [Prova del catalogo Java](../tools/java-oracles/registry-pending-removal/README.md): record durevole, marcatore volatile; non è il ripristino completo.

Piano M4 ripreso: [sequenza di integrazione e gate](superpowers/plans/2026-12-03-m4-provider-integration.md). Incarico attivo: [provision/reconcile/scale/stato](superpowers/plans/2026-12-03-kubernetes-resource-operations.md). Preparato e verificato il [contratto Java del PATCH ambiente](reviews/2026-12-03-kubernetes-environment-update-wire.md), inclusa resourceVersion; implementazione Rust nel passo successivo.

D24 approvata il2026-12-03: il port rispetterà il massimo fra backoff e Retry-After valido nelle richieste di gestione Kubernetes, correggendo il difetto Fabric8 riprodotto nell’[issue Java #299](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/299). Limiti dei tentativi, cancellazione e SDK invariati. [Decisione e prova](reviews/2026-12-03-kubernetes-retry-after.md); implementazione privata accettata nel seguito; integrazione pubblica ancora aperta.

### 2026-12-03 — client Kubernetes condiviso e retry D24

Fondazioni private accettate: rinnovo token condiviso e retry di gestione con attesa Retry-After,878 test core passati/1 ignorato; SDK262 invariati. [Revisione](reviews/2026-12-03-kubernetes-management-retry-implementation.md). Nessuna feature pubblica Kubernetes ancora abilitata: bootstrap, corpi/timeout, watch e lifecycle provider/D23 restano aperti. Prossimo incremento: osservazione compatta degli EndpointSlice.

M4: accettata la [fondazione privata EndpointSlice](reviews/2026-12-03-kubernetes-endpointslice-watch.md):910 test core passati/1 ignorato, stato compatto, cancellazione e riconnessioni limitate; grafo core e262 SDK invariati. La parità completa del recupero Fabric8 (inclusa l’euristica per watch vuoti) resta un gate prima del provider pubblico. Prossimo incremento: pool ordinario dei Pod. Nessuna nuova misura di footprint o completamento D23 implicito.

M4: accettato il [pool ordinario privato dei Pod](reviews/2026-12-03-ordinary-replica-pool.md):925 test core passati/1 ignorato, limiti globali/per-Pod, round-robin e lease con rilascio idempotente. Corrette in revisione la distinzione readiness/membership e la chiusura del proprietario. Nessuna dipendenza o modifica SDK; integrazione fisica/provider/catalogo ancora aperta.

M4: accettato il [recupero dei watch EndpointSlice vuoti](reviews/2026-12-03-kubernetes-fast-empty-watch-recovery.md):942 test core passati/1 ignorato, nuova lista dopo chiusura immediata senza messaggi, attesa cancellabile e isolamento per namespace. Nessuna dipendenza o modifica SDK. Prossimo incremento: deadline degli header nel client di gestione; provider pubblico, bootstrap e D23 restano aperti.

[Checkpoint release `46c82bc`](testing/m4-core-release-checkpoint.md): core 7,18 MiB e code/controller 7,64 MiB. Core BASIC 5,58 MiB RSS mediana dopo 64 registrazioni inattive/scrape; protocollo controller 45 cicli con massimo osservato 11,29 MiB. Nessun costo Kubernetes, picco continuo o completamento del port implicito.

M4: accettate le [deadline del client di gestione Kubernetes](reviews/2026-12-03-kubernetes-management-timeouts.md):955 test core passati/1 ignorato, timeout degli header distinto dal limite comprendente il replay401, corpi fuori deadline, cancellazione e retry watch preservati. Bootstrap, provider pubblico e D23 restano aperti; SDK invariati.

D27 proposta, in attesa: overflow del limite globale del pool Kubernetes, riprodotto in quattro casi con le classi Java originali; [issue #301](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/301), [proposta](reviews/2026-12-03-kubernetes-pool-limit-overflow.md). Nessuna correzione Rust assunta senza decisione.

### 2026-12-04 — decisioni di compatibilità

D25 approvata: notificare vecchio e nuovo servizio dopo il cambio di etichetta EndpointSlice, una sola volta se identici. D26 approvata: errore esplicito per contesto mancante/inesistente nel kubeconfig non vuoto selezionato; fallback al service account per file assenti/vuoti. Implementazione e verifica separate dall’approvazione. D27 resta in attesa.

D27 approvata il 2026-12-04: prodotto senza overflow e tetto i32::MAX per il limite globale del pool; invariati limiti per Pod, SDK e validazione degli input. Non rimangono decisioni D25–D27 pendenti; implementazioni ancora da accettare.

### 2026-12-04 — composizione privata Kubernetes accettata

977 test core passati/1 ignorato, dipendenze normali e SDK262 invariati. [Revisione](reviews/2026-12-04-kubernetes-private-provider.md). D25 e D27 implementate e verificate; D26 approvata guida il [prossimo bootstrap](superpowers/plans/2026-12-04-kubernetes-bootstrap-sources.md). Nessuna feature pubblica Kubernetes ancora abilitata.

D28 proposta: policy delle CA esplicite e rifiuto dei bundle invalidi, [prova e scelta](reviews/2026-12-04-kubernetes-ca-trust.md); difetto Java [#302](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/302). Bootstrap D26 in revisione, non ancora accettato.

D28 approvata il 2026-12-04: solo bundle CA esplicito quando presente, rifiuto all’avvio di bundle vuoti/malformati; CA di sistema se nessun bundle fornito. Implementazione ancora da accettare, SDK invariati.

Il [bootstrap privato D26/D28](reviews/2026-12-04-bootstrap-single-snapshot-root-review.md) è accettato dopo la correzione della doppia lettura e 1.039 test locali passati, uno ignorato. Il provider pubblico e il refresh restano aperti; i controlli architetturali v2 fanno parte delle nuove accettazioni.

Estrazione privata delle credenziali accettata: [revisione indipendente](reviews/2026-12-04-kubernetes-credential-extraction.md), 1.058 test core passati/uno ignorato, SDK invariati. Riusa selezione e parsing del bootstrap, senza nuovi proprietari o dipendenze normali.

Anche il [refresh privato su HTTP 401](reviews/2026-12-04-kubernetes-source-facade-root-review.md) è accettato: 1.075 test core passati/uno ignorato, 17 prove mirate nella verifica finale, fmt/Clippy e controlli architetturali superati. Conserva il trasporto TLS, pubblica le credenziali in un unico stato e disabilita retry nativi concorrenti. Prossimo incremento: refresh preventivo dopo oltre 60 secondi; plugin e provider pubblico restano aperti.

D29: [nessuna credenziale exec nei log](reviews/2026-12-04-exec-credential-logging.md).
Difetto Java riprodotto e segnalato nella [issue #303](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/303).
La correzione Rust rientra nell'autorizzazione permanente sui bug dimostrati;
sarà verificata nell'integrazione exec, ancora da implementare. Nessuna modifica SDK.

Accettato il [refresh preventivo delle sorgenti](reviews/2026-12-04-kubernetes-proactive-refresh-root-review.md): soglia stretta oltre 60 secondi sull'orologio di sistema, stesso stato e stessa pubblicazione del refresh 401, nessun task periodico. Verifica indipendente: 1.087 test passati/uno ignorato, fmt/Clippy e gate architetturali superati, SDK invariati. Integrazione exec/OIDC e provider pubblico ancora aperti.

Verificati indipendentemente i 17 esiti originali exec. [D30/D31](reviews/2026-12-04-exec-outcomes-root-review.md) correggono espansione implicita degli argomenti e contaminazione stdout/stderr (issue Java #304/#305); D29 comprende anche gli errori del parser. [Piano exec](superpowers/plans/2026-12-04-kubernetes-exec.md): esecutore privato affidato a DeepSeek xhigh, integrazione soggetta a revisione separata. Prova Tokio locale: nessun nuovo pacchetto risolto, avanzamento asincrono e cancellazione del figlio diretto verificati. Non costituisce accettazione del provider o del footprint completo.

[D32](reviews/2026-12-04-auth-provider-source-scope.md): correggere la classificazione OIDC dei payload Base64URL e delle scadenze oltre i 32 bit. Quattro osservazioni originali ripetute due volte; issue Java #306. Correzione autorizzata dalla policy sui bug dimostrati, da implementare nell'incremento OIDC successivo a exec. Nessuna nuova decisione utente pendente.

Accettato l'[esecutore exec privato](reviews/2026-12-04-kubernetes-exec-root-review.md): 1.111 test core passati/uno ignorato, otto ripetizioni della cancellazione passate, fmt/Clippy e gate architetturali superati; SDK262 invariati. A8 documenta il cleanup esplicito necessario per il difetto Tokio riprodotto. D29/D30/D31 implementate nell'esecutore, integrazione bootstrap/refresh ancora da completare (Task 2), provider pubblico ancora chiuso.

[D33](reviews/2026-12-04-auth-provider-source-scope.md): il refresh OIDC senza CA esplicita né CA di fallback deve mantenere la fiducia predefinita del client, evitando il NullPointerException Java #307. Tre casi originali con issuer HTTP locale riprodotti due volte; nessuna prova TLS o persistenza su file implicita. Correzione registrata per il prossimo incremento OIDC; DeepSeek resta assegnato all'integrazione exec.

Integrazione exec privata Task 2 accettata: [revisione indipendente](reviews/2026-12-04-exec-integration-checkpoint.md), 1.121 test passati/uno ignorato, fmt/Clippy e controlli architetturali superati, SDK262 invariati e cinque hash congelati verificati. Nessuna feature pubblica o nuova dipendenza. Il prossimo lavoro segue la [mappa del provider pubblico](reviews/2026-12-04-public-provider-integration-map.md), non un'estensione OIDC/Fabric8.

D23: [fondazione stato/risposta accettata](reviews/2026-12-04-removal-pending-root-review.md), 1.131 test passati/uno ignorato, controlli architetturali e SDK262 invariati. Nessun provider pubblico o cleanup effettivo implicito; prossimo incarico: Task1 del [piano di integrazione gestita](superpowers/plans/2026-12-04-managed-provider-integration.md).

### Configurazione a caldo

Il server espone `runtime-config` su attivazione esplicita, con limiti di
ammissione e cambio dello scheduler nelle build con code. Nella verifica
locale, 1.060 test di libreria e quattro prove HTTP passano con entrambe le
code, con un test di libreria ignorato. Passano anche le quattro prove HTTP
del profilo senza code. La correzione del [bug Java #318](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/318)
restituisce 422 per valori nulli senza avanzare la revisione. I comandi CLI
`control-plane config get/validate/patch` sono verificati anche contro il
server Rust locale. Una quinta prova HTTP verifica che il cambio con lavoro
pendente preservi la coda e che l’invocazione parta una sola volta. Resta
aperta la risposta HTTP in caso di rifiuto interno del motore.
[Contratto e riproduzione](superpowers/plans/2026-12-04-runtime-config.md)

### Validazione immagini Kubernetes

La registrazione Kubernetes `DEPLOYMENT` valida l’immagine prima di
applicare Deployment e Service o scrivere il catalogo. Il validatore usa
il client del provider e la stessa pull policy del Deployment, configurabile
con `nanofaas.k8s.image-pull-policy`. Gli errori immagine diventano HTTP
422, 424 o 503 secondo la causa. Il [bug Java #319](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/319)
è riprodotto con il validatore originale e Fabric8 su loopback. Rust
richiede una creazione confermata e l’UID della risorsa per il cleanup.
Nel profilo Kubernetes passano 1.029 test di libreria, con uno ignorato.
Una prova con il binario su loopback verifica anche il namespace del
kubeconfig, la pull policy, i due rifiuti HTTP e il catalogo intatto.
[Riproduzione e perimetro](../tools/java-oracles/k8s-image-validation-create-conflict/README.md)

L’inventario immagini Kubernetes per il futuro collector P2P è verificato
con tre prove locali. Le pagine dei Node riportano una cache di freschezza
sconosciuta. Il gestore conserva al massimo il numero di voci richiesto e
interrompe l’intera lettura alla scadenza. La correzione del
[bug Java #320](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/320)
esclude dal limite i record senza nomi. L’inventario è compilato solo nei
test finché il collector P2P non lo richiama.
[Riproduzione e prove](../tools/java-oracles/k8s-image-inventory-limit/README.md)

### Forecasting nativo

Holt e ARI calcolano una previsione da finestre complete già acquisite.
L’aggiornamento Holt è condiviso con SOJOURN, che mantiene i propri pesi
e la propria semantica a un passo. Un solo conteggio per finestra e
generazione alimenta EWMA e lo storico per il trend. Le prove distinguono
assenza di traffico osservato, zero, dati scaduti e cambio di generazione.
Il router collega lo stato alle invocazioni esterne valide usando la
generazione già risolta durante il dispatch. Il refresh usa il task già
posseduto dal control plane. Lo store Oracle pubblica una traccia immutabile
con revisione crescente e conserva una sola copia indicizzata delle righe.
[Casi Java riproducibili](../tools/java-oracles/forecasting-native-models/README.md)
· [Confronto con Oracle Java](../tools/java-oracles/forecasting-oracle/README.md)

La feature Cargo `forecasting` compone le route Oracle e il relativo
OpenAPI. Per avviarla servono `nanofaas.forecasting.enabled=true`,
`node-id`, `window` e `max-age`. Il provider predefinito è EWMA.
La route richiede `If-Match` per gli upload, con limite di 8 MiB e 100.000
righe. Il binario core resta privo delle dipendenze opzionali della feature.
Con `runtime-config` abilitato, `GET`, `POST .../validate` e `PATCH`
sul namespace `forecasting` usano la revisione amministrativa condivisa.
Il cambio di provider o parametri mantiene le finestre già raccolte.
Si applica alla query successiva e dura fino al riavvio. L’offload resta
da collegare al forecast.
[Validazione riproducibile](../tools/java-oracles/forecasting-selection/README.md)

La feature `forecasting-wasm` richiede anche `forecasting` e rende
selezionabile `holt_wasm` all’avvio e via `runtime-config`. Usa il
guest Java già compilato. Il runtime possiede una sola istanza per
control plane con forecasting abilitato. In caso di errore del guest
la previsione è MISSING. Il calcolo dell’intervallo e lo storico restano
condivisi con i modelli nativi.
[Provenienza e verifiche WASM](../platform/modules/forecasting-wasm/assets/README.md)
[Contratto della traccia](../platform/modules/forecasting/openapi/forecasting.json)
La [ricetta release WASM](../recipes/forecasting-wasm.yaml) compone anche
`runtime-config`. La [prova locale del binario](testing/forecasting-wasm-release.md)
verifica l’avvio e due cambi di provider a caldo. Il binario misura
9,57 MB e il picco RSS mediano della prova breve è 7,59 MB.


### Raccomandazione dell’autoscaler interno

Il calcolo delle repliche usa le osservazioni delle metriche e il numero
di repliche pronte. Conserva sia la raccomandazione sia il valore entro
i limiti configurati. La decisione usa le repliche desiderate e pronte
dello stesso campione, con protezioni su rollout e cooldown.
[Oracolo Java per i target](../tools/java-oracles/autoscaler-metric-targets/README.md)

Il calcolo riusa un solo campione per tipo di metrica a ogni decisione.
Due target `rps` possono quindi essere configurati in qualsiasi ordine
senza consumare due volte il delta del contatore. Il caso è riprodotto
con il resolver e il calcolatore Java originali.
[Bug Java #321](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/321) ·
[Riproduzione locale](../tools/java-oracles/autoscaler-duplicate-rps/README.md)

Il campionatore usa i conteggi della capacità e della coda. Conserva
un solo valore cumulativo per funzione con target RPS, scarta il confronto
tra generazioni e produce una sola osservazione per il calcolo. La prova
locale esercita la capacità reale e il cambio di generazione.

Il coordinatore del catalogo ha una scrittura condizionale. Ricontrolla
sotto il lock seriale la generazione,
gli input della decisione e il target desiderato del campione prima di
salvare o contattare il provider. Il PATCH conserva la generazione di
invocazione. La prova copre DELETE seguito da ricreazione, PATCH, una
decisione automatica accodata durante la scrittura manuale e una
decisione valida. Usa il catalogo persistente e un Engine Docker simulato
su socket Unix. Per ripeterla dalla radice con la toolchain del progetto:

```sh
cargo test --locked --offline -p nanofaas-control-plane --lib \
  autoscaler_rejects_stale_catalog_observations_before_writing
```

La feature Cargo `autoscaler` con una delle code abilita il worker
`INTERNAL` sui provider gestiti Docker e Kubernetes. Il worker possiede
campioni, cooldown e stato di avanzamento del rollout. Il catalogo conserva
il target e i provider forniscono lo stato delle repliche. Il periodo legge
`nanofaas.scaling.poll-interval-ms` e ha default di 5000 ms. Le letture
contemporanee sono al massimo otto, con un secondo per lettura.

La prova del binario con Engine simulato porta manualmente una funzione a
due repliche e osserva la riduzione automatica a una. Verifica sia il
catalogo persistente sia la richiesta di rimozione dell'ID della seconda
replica. Riutilizza la [fixture Docker su namespace locale](superpowers/plans/2026-12-04-local-container-providers.md),
con `--features autoscaler,async-queue,container-deployment-provider` e il
filtro `binary_docker_autoscaler_persists_a_positive_replica_target`.

Se il provider fallisce dopo il commit di una decisione automatica, il ciclo
successivo riapplica lo stesso target senza riscrivere il catalogo. Il
coordinatore verifica sotto il lock che il retry appartenga ancora alla
stessa funzione e alla stessa operazione pendente. Un resize manuale può
sostituire il target pendente. La prova del binario
`binary_docker_autoscaler_retries_committed_target_after_engine_error`
inietta un 500 alla rimozione e verifica il retry sullo stesso ID.

Le invocazioni sincrone e accodate possono risvegliare un deployment
`INTERNAL` con minimo zero. Il catalogo applica il passaggio da zero a
una replica solo alla generazione richiesta. Se la replica è già stata
richiesta, il comando lascia intatto il target positivo. Il dispatch
ricontrolla generazione, target e disponibilità prima di acquisire la
replica. La prova `binary_docker_autoscaler_wakes_zero_replica_function`
esercita due invocazioni concorrenti, un solo avvio del container e il
target persistente. Usa la stessa composizione Docker e lo stesso namespace
della prova sui target positivi.

La discesa automatica a zero richiede una raccomandazione a zero e assenza
di lavoro per 60 secondi di osservazioni. Il catalogo sospende l'acquisizione
di nuove lease della generazione inattiva e ricontrolla le prenotazioni
logiche. Le chiamate che entrano in coda durante il salvataggio aspettano la
riapertura del dispatch. Un risveglio in corso possiede già una lease e
impedisce la riduzione. Un tentativo a zero rifiutato o fallito riavvia
la finestra. La prova `binary_docker_scale_zero_round_trip` usa il tempo
reale del binario e la stessa composizione Docker della prova a target
positivi. Verifica la rimozione dell'ID precedente e il successivo risveglio.

Sul binario Kubernetes con API simulata, due invocazioni restano in attesa
quando l'EndpointSlice appare pronto ma il Deployment riporta ancora la
generazione precedente. Entrambe partono dopo la conferma della generazione
corrente e una sola scrittura raggiunge `/scale`. Il registro conserva lo
stesso marcatore dopo la conferma della scrittura e lo rimuove solo per una
verifica di readiness dello stesso risveglio. Una conferma tardiva non può
rimuovere il marcatore di un risveglio successivo della stessa registrazione.
Prova locale:

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features autoscaler,sync-queue,k8s-deployment-provider --test catalog_restart \
  binary_kubernetes_wake_up_fences_later_invocations_until_current_readiness
```

La prova `binary_kubernetes_scale_zero_round_trip` usa la stessa fixture e
attende il vero intervallo di inattività. Conferma la sequenza `/scale`
`1, 0, 1`, i target persistenti e la riuscita dell'invocazione successiva.
Per eseguirla, sostituire il filtro del comando precedente con
`binary_kubernetes_scale_zero_round_trip -- --ignored`.

Il timeout di risveglio e l'intervallo tra le letture usano
`nanofaas.deployment.wakeup.timeout` e `nanofaas.deployment.wakeup.poll-interval`,
con default di 30 s e 250 ms. La prova `binary_kubernetes_wake_up_uses_the_configured_deadline`
osserva sia il polling rapido sia la scadenza senza dispatch. Rust rifiuta
all'avvio durate non rappresentabili come nanosecondi con segno.
[Issue Java #329](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/329) ·
[Riproduzione locale](../tools/java-oracles/wake-up-duration-overflow/README.md).

Con il provider Kubernetes, registrazione e ripristino di un target positivo
iniziano con lo stesso controllo di readiness del risveglio. Il controllo
usa gli stessi timeout e intervallo anche nelle build senza `autoscaler`.
La prova `binary_kubeconfig_runs_managed_function_in_both_catalog_modes`
riavvia il binario con due repliche salvate e un EndpointSlice ancora pronto.
L'invocazione attende `observedGeneration` corrente e poi raggiunge il
runtime senza ulteriori scritture a `/scale`. La prova gira con
`k8s-deployment-provider` da solo e insieme ad `autoscaler,sync-queue`.

Le invocazioni concorrenti in attesa della stessa transizione Kubernetes
condividono la GET al Deployment e verificano l'EndpointSlice corrente.
Una lettura positiva può essere riutilizzata fino a
`nanofaas.deployment.wakeup.ready-observation-max-age`, entro il tetto di
freschezza Java di 5 s. Anche il valore predefinito è 5 s.
Le letture negative, gli errori e le letture precedenti a una mutazione
del Deployment non valgono per il poll successivo. Se una nuova GET
fallisce, il gate può usare l'ultimo campione positivo della stessa revisione
entro 20 s dall'osservazione, purché il servizio avesse e abbia ancora un
endpoint disponibile. Un risultato riuscito con zero repliche pronte
sostituisce il campione positivo precedente.
Ogni invocazione conserva la propria scadenza. Se scade il chiamante che
esegue la GET, quello in attesa può riprendere la lettura. Le prove
`binary_kubernetes_wake_up_fences_later_invocations_until_current_readiness`
e `binary_kubernetes_wake_up_uses_the_configured_deadline` tengono aperta
la GET per esercitare entrambi i percorsi.

`xtask` può comporre `autoscaler` con almeno una coda secondo il descriptor
Java. La [ricetta Kubernetes release](../recipes/kubernetes-autoscaler.yaml)
con la coda sincrona produce binario e manifest. Rimane un'anteprima.
Se la prima lettura fallisce senza un campione positivo riutilizzabile,
il tentativo termina con `DEPLOYMENT_WAKE_UP_FAILED`, come in Java. Rust
espone il messaggio stabile `DEPLOYMENT_WAKE_UP_REPLICA_STATUS_UNAVAILABLE`.
Un risveglio a zero effettua questa lettura prima di chiedere una replica.
Dopo una prima lettura riuscita o una scrittura di scala già confermata,
gli errori di lettura successivi lasciano proseguire il polling. La prova
`binary_kubernetes_fails_the_first_read_without_a_ready_observation`
copre target positivo, target zero e recupero alla richiesta successiva.
[Manifest, prova locale e misura dell'anteprima](testing/m4-kubernetes-release-preview.md#release-con-autoscaler-e-coda-sincrona)

Dalla prima decisione valida, Prometheus espone raccomandazione, target
limitato, indicatore di limite e rapporto in millesimi, anche nel profilo
BASIC. La rimozione ritira i gauge della generazione. Il rapporto arrotondato
usa un intero con segno a 64 bit. La prova del binario
`binary_kubernetes_autoscaler_exports_wide_ratio_and_retires_gauges` osserva
`2500000000` con un'invocazione in corso, il target limitato a una replica e
la rimozione dei gauge dopo DELETE.
[Riproduzione del gauge Java #330](../tools/java-oracles/autoscaler-ratio-gauge/README.md).

Con un provider gestito attivo, `deployment_wakeups_in_flight` conta le
generazioni con almeno un'invocazione in attesa di readiness. Le prove del
binario Kubernetes verificano un valore di uno con due chiamanti sullo
stesso risveglio, ancora uno dopo la scadenza del primo e zero quando
termina l'ultimo. La prova del core verifica che la famiglia sia assente
quando nessun provider gestito è attivo.

Lo stesso scrape espone `deployment_wakeup_protected_functions`, che conta
le generazioni protette da una lease di dispatch mentre attendono readiness,
e `deployment_wakeup_tracked_generations`, che include anche scale-up di
risveglio e riduzioni automatiche in corso. L'unione conta una generazione
una volta. La prova `binary_kubernetes_scale_zero_round_trip` sospende il
PUT a zero e osserva una generazione tracciata e zero protette. I gauge
tornano a zero a lavoro concluso.

La prova `binary_kubeconfig_runs_managed_function_in_both_catalog_modes`
osserva zero GET aggiuntive per un campione ancora valido e una GET fallita
seguita da un dispatch sul campione precedente. La prova
`resize_invalidates_cached_and_in_flight_positive_readiness`
trattiene una GET positiva mentre cambia il target e verifica che la risposta
non possa essere riutilizzata o confermare readiness nel catalogo.

### Offload one-shot

La conversione del carico per il solver usa il quanto decimale e
l’arrotondamento HALF_UP della baseline Java. Le tracce Oracle richiedono
un carico esattamente sulla griglia. Il residuo con segno e la domanda di
servizio scalata sono verificati sui bit del risultato Java. Il convertitore
è disponibile nei test fino al collegamento con il costruttore dell’epoca.
[Oracolo Java e verifiche](../tools/java-oracles/one-shot-flow-units/README.md)

Lo store dei profili di calibrazione verifica il contenuto originale,
la revisione attesa, il formato e la compatibilità con l’epoca. Mantiene
fino a 128 profili e contabilizza al massimo 32 MiB di upload correnti.
Gli snapshot già acquisiti rimangono validi durante una sostituzione.
[Confronto con Java](../tools/java-oracles/one-shot-service-profiles/README.md)

La feature Cargo esplicita `offload-profile-api` rende eseguibile il
caricamento HTTP dei profili di calibrazione. La build core risponde
404 alla rotta. L’anteprima è circoscritta al caricamento e mantiene
lo stesso insieme di pacchetti del core. Configurazione operativa e
attivazione restano aperte.
[Comandi e contratto HTTP](../tools/java-oracles/one-shot-service-profiles/README.md)

La prova integrata acquisisce il profilo tramite HTTP, confronta la
calibrazione con una registrazione Docker e alimenta il solutore con
la previsione Oracle dell’applicazione. Prima della pubblicazione
il control plane verifica la revisione attesa e il budget. La
configurazione operativa e il congelamento dell’epoca sono ancora
collegati tramite comandi interni di prova.
[Comando di riproduzione](../tools/java-oracles/one-shot-service-profiles/README.md)

La stessa prova avvia l’asta V2 con le etichette della griglia, il
digest dell’immagine e i limiti della revisione acquisita. Verifica
il rifiuto di un’asta scaduta o fuori griglia e di un solutore privo
del budget necessario. Due partecipanti scambiano batch e ricevute
V2 prima che l’attuatore pubblichi il percorso locale. Nel passaggio
all’attuatore la sessione conserva le impronte dei batch già accettati
dell’ultima asta conclusa con successo. Fino alla scadenza di attivazione
il peer corrente può ritentare gli stessi byte. La prova verifica il
ritentativo dopo la pubblicazione, il rifiuto di byte alterati e la
scadenza della ricevuta mentre il piano è ancora attivo. Restano aperti
il montaggio delle API di preparazione e il collegamento al roster
scoperto dal servizio P2P.

Il driver degli scambi V2 avanza le fasi servendo un canale in ingresso
limitato e le richieste in uscita entro il parallelismo configurato.
L’adattatore collega `nanofaas.oneshot.v2` all’inbox del coordinatore.
La prova usa due servizi P2P su TCP locale, scarta una ricevuta dopo
l’accettazione e completa l’asta ritrasmettendo gli stessi byte. Un test
con tempo virtuale verifica il timeout di ogni tentativo e il limite
dell’intera asta. L’asta di prova usa uno stub Docker e un roster noto.

L’attivazione locale e lo scambio READY e READY_ACK condividono il
budget di preparazione, limitato anche dalla scadenza dell’epoca. Durante
l’attesa il driver continua a servire il canale in ingresso. Se la
risposta a READY_ACK va persa, il venditore conserva la capacità
prenotata e il compratore lascia il traffico senza conferma al percorso
cloud. Il piano locale già pubblicato può essere finalizzato dopo il
budget di preparazione. Le ricevute restano valide fino alla scadenza
dell’epoca. Le prove usano il topic `nanofaas.oneshot.ready.v2` su TCP
locale. Verificano la conferma in entrambi i nodi quando la ricevuta
arriva e la conservazione della capacità sul venditore quando la
ricevuta dell’ACK scade prima di essere inviata. Una nuova candidatura
fa ritirare una preparazione scaduta, anche dopo la cancellazione
dell’attesa. Il catalogo conferma il rilascio prima che il successore
possa essere registrato. La prova mantiene un’invocazione in corso
durante il primo tentativo, cancella il secondo attendente a salvataggio
avviato e verifica il rilascio e l’attivazione successiva.
[Lifecycle e comandi di verifica](testing/one-shot-offload-actuation.md)

Il lifecycle one-shot parte senza una sessione operativa. La prima
preparazione manuale valida o il primo avvio pianificato riuscito
fissa sessione e griglia. Il router di prova rifiuta l’attivazione
di un’altra sessione e permette di sostituire la configurazione prima
che una richiesta valida la impegni.
[Prove HTTP e comando locale](testing/one-shot-offload-actuation.md)

Il comando interno di attivazione V2 restituisce il piano immutabile
installato, le repliche richieste e pronte e l’esito `PREPARED` oppure
`DEGRADED`. Una richiesta ripetuta per l’ultima epoca conclusa con un
piano restituisce lo stesso piano, anche se la relativa finestra di
routing è terminata. La prova interrompe l’attesa durante READY,
riprende entro il budget originale e ripete l’attivazione senza
nuovi scambi o mutazioni. Un task del servizio possiede il lifecycle
e mantiene una richiesta e un esito condivisi per l’ultima epoca
predisposta. Il test locale cancella l’unico chiamante durante un
salvataggio, poi osserva le ammissioni riaperte prima di inviare due
nuove richieste, che ricevono lo stesso esito. Lo shutdown attende
il rilascio del catalogo e può essere ritentato se una funzione ha
ancora lavoro in corso. Restano il comando HTTP operativo e la
composizione con il servizio P2P di produzione.

La selezione delle rotte può leggere il piano del servizio senza
passare dal task di attivazione. Durante il cambio di allocazione,
il vecchio piano viene ritirato prima di modificare le repliche.
Le richieste della generazione selezionata e gli hop ritardati da
peer ancora attivi possono scegliere la coda locale. Un hop della
nuova epoca viene rifiutato finché il piano non è pronto. Appena le ammissioni riaprono
viene pubblicato il piano locale, prima delle conferme dei peer.
I test locali verificano questa sequenza e il ritiro allo shutdown.
L’ammissione locale usa la vista del piano per proteggere il dispatch.
Le rotte remote richiedono anche la verifica del peer al momento
dell’invio.

La verifica dell’input calibrato usa il serializzatore JSON già
presente nel port. I sei payload delle ricette one-shot producono
gli stessi digest dell’oracolo Java. Il chiamante sincrono locale
usa il normale dispatch Docker dopo i controlli di calibrazione
e il tentativo fisico ricontrolla generazione, revisione ed epoca.
Il collegamento è esercitato tramite HTTP e Docker simulato nei
test. La composizione di produzione resta aperta. I confronti generali tra Jackson e serde sono fuori dalla
verifica dei payload delle ricette, inclusi decimali, Unicode e
casi limite dei parser.
[Payload e riproduzione](../tools/java-oracles/one-shot-workload-hash/README.md)

La rotta esplicita cloud del piano attivo usa lo stesso pool HTTP
delle invocazioni. Conserva l’identificativo pubblico e il risultato
idempotente all’origine, inoltra un solo hop e accetta l’envelope
pubblico del destinatario. Non acquisisce uno slot locale e non
ritenta un errore cloud. In loopback una funzione con tutti gli slot
locali occupati esegue il carico remoto. Un replay usa il risultato
archiviato e un 503 produce una sola richiesta. Il fallback
`LOCAL_THEN_CLOUD` riusa l’ammissione logica quando manca uno slot
diretto o la coda rifiuta il ticket per capacità o attesa stimata.
Un ticket accettato resta locale. Le prove locali esercitano
l’ammissione diretta, la coda per funzione e quella sincrona.
Senza un piano pronto, la stessa rotta cloud usa epoca `0` se
l’identità locale è disponibile. Il dispatch ricontrolla la vista
prima dell’invio e rifiuta una rotta inattiva superata dall’attivazione
o dal drain. Il piano attivo conserva la revisione acquisita
dall’asta, anche se cambia l’indirizzo cloud nella configurazione
corrente. Alla scadenza del piano il fallback legge la revisione
corrente e la ricontrolla al dispatch. Restano l’invio ai peer e
il collegamento al servizio di produzione.

Il servizio della sessione ora espone un router per
`PUT /v1/admin/offload/one-shot/config` con `If-Match`. La prova
locale monta il router con un adattatore peer simulato, pubblica
una revisione V2 manuale e la passa alla preparazione. Il comando
riusa i controlli di catalogo e calibrazione e passa dalla stessa
coda limitata della sessione. Il binario deve ancora montare il
servizio con il trasporto effettivo. Il comando HTTP `prepare`
acquisisce revisione, sessione, griglia e origine monotona prima
di interrogare il forecast. Usa l’asta con un solo ingresso
limitato, restituisce `NEGOTIATED` e lascia l’allocazione al
comando successivo. Nello stesso router, `POST .../epochs/{epoch}/activate`
restituisce il piano e i conteggi dal risultato conservato dal
servizio. Il client può ripetere la richiesta dopo una disconnessione
senza riavviare l’attivazione. Le prove locali esercitano la
sequenza config, prepare e activate e il rifiuto dopo un cambio
dei peer. Con forecast operativo mancante o scaduto, il piano usa
il round-robin Java per allocare capacità locale entro il budget
di memoria. Il nodo partecipa alle fasi d’asta senza scambiare
capacità, e il piano attivo prova il locale prima del cloud.
Un Oracle incompleto resta un errore.

`GET /v1/admin/offload/one-shot/status` legge il catalogo e
la vista pubblicata senza accodarsi al task della sessione.
Mostra separatamente la revisione corrente e quella del piano
finché questo è valido. Mostra gli endpoint che l’adattatore
ha effettivamente fornito. `PUT .../clock-health` acquisisce
il campione UTC esterno usato da `clockHealthy`. Un campione
con lo stesso timestamp può correggere l’offset e mantiene
l’età originale. La diagnostica è indipendente dai timer
monotoni di V2.

`POST .../drain-and-release` ritira le rotte dopo la scadenza
dell’impegno e ripristina la capacità configurata dopo la
conclusione delle invocazioni fisiche. Il rilascio invalida
i risultati ripetibili dell’epoca e conserva il vincolo di
monotonicità. [Prove locali](testing/one-shot-offload-actuation.md#rilascio-amministrativo)
e [riproduzione Java #332](../tools/java-oracles/one-shot-drain-activation/README.md).

`GET .../epochs/{epoch}/events` espone gli esiti della negoziazione
e dell’attivazione V2 manuale. Conserva fino a 10.000 eventi per nodo
con cursore crescente, pagine limitate e digest dell’array restituito.
[Contratto e prove locali](testing/one-shot-offload-actuation.md#eventi-di-epoca).

L’esito di `activate` contiene le osservazioni READY e ACK per
assegnazione, ordinate per ID. Conserva lo stesso report al replay.
Le quantità sono in quanta e il flusso cloud proviene dal piano
finalizzato. [Prove locali](testing/one-shot-offload-actuation.md#diagnostica-per-assegnazione).

La pianificazione V2 ha un codec e uno stato di sessione verificati
in locale. Il recupero richiede uno STATUS correlato da un peer
ancora attivo. Un’unica richiesta STATUS appartiene allo stato
armato e viene annullata quando una proposta contigua la sostituisce
o al disarmo. [Prove](testing/one-shot-offload-actuation.md#pianificazione-v2)
e [riproduzione Java #333](../tools/java-oracles/one-shot-status-overlap/README.md).

Il router locale accetta l’avvio da `POST .../sessions/{session}/start`
quando viene montato con l’adattatore di pianificazione. Il task della
sessione usa il timer monotono per negoziare e attivare e risponde a
`STATUS` e ai duplicati durante le attese del catalogo. Il passaggio
alla configurazione manuale disarma la sessione. Restano il trasporto
P2P operativo, il montaggio nel binario e la modalità V1.

I payload numerici che eccedono il range finito di binary64 sono
rifiutati per evitare la collisione Java con le stringhe `"Infinity"`
e `"-Infinity"`. [Issue Java #331](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/331)

Lo schema del port dichiara lo stesso massimo di 128 voci per funzioni e
co-location applicato dall’upload. Il limite dichiarato nello schema Java
era di 100.000 voci. [Issue Java #322](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/322)

Il percorso Oracle del solver verifica la griglia sulla media ponderata
esatta delle righe, calcolata dalle durate in nanosecondi. Accetta anche le
tracce esatte che Java rifiuta dopo l’arrotondamento della media e continua
a rifiutare i carichi fuori griglia. La prova collega lo store e il
convertitore nei test. [Bug Java #323 e riproduzione](../tools/java-oracles/one-shot-oracle-grid/README.md)

Il solver locale LSP e LSPr_x conserva l’ordine delle scelte a parità di
costo. Verifica prima i limiti di memoria e lavoro e scarta ogni risultato
parziale alla scadenza. La stessa suite di 80 casi è eseguita sul solver
Java e sul port Rust. Il solver è compilato nei test, in attesa del
collegamento all’input e al ciclo dell’epoca.
[Contributo DeepSeek, revisione e prove](../tools/java-oracles/one-shot-solver/README.md)

La preparazione locale dell’epoca collega catalogo, profilo, forecasting
ed LSP nel profilo di test con `forecasting`. Verifica generazione, digest,
backend, runtime, quote, co-location e controllo fisico delle repliche
prima di produrre l’input. Una selezione dei parametri di forecasting vale
per tutta l’epoca. Un cambio di revisione Oracle durante le query invalida
l’input. La prova passa dal catalogo Rust al solver con un carico Oracle
esatto che Java rifiuta. Restano configurazione, API e ciclo di attuazione.
[Confini e verifica locale](testing/one-shot-epoch-input.md)

L’asta locale riproduce l’ordinamento delle offerte, i prezzi proposti, le
richieste aggregate e il riparto proporzionale della memoria. Le richieste
di sola memoria producono conteggi di repliche e restano fuori dalle
assegnazioni di traffico. I due calcoli sono verificati nei test. Restano
lo stato dei round, le conferme e il trasporto tra nodi.
[Confronto con il motore Java](../tools/java-oracles/one-shot-auction/README.md)

Lo stato locale del venditore apre e chiude i round, ignora i duplicati e
le offerte di altri round e conserva gli impegni dei round precedenti.
La pubblicazione delle assegnazioni avviene dopo il ricalcolo LSPr_x.
Una scadenza conserva il piano e i prezzi precedenti. Le conferme possono
solo ridurre la quantità provvisoria. Il passo è verificato nei test sullo
stesso scenario eseguito da Java. Restano ricezione lato compratore,
scambio delle conferme e attuazione nei provider.
[Prova del round](../tools/java-oracles/one-shot-auction/README.md)

Lo stato d’asta di ogni nodo ora riceve offerte, assegnazioni provvisorie
e conferme di readiness. Verifica le identità del compratore e del
venditore prima di applicare i messaggi. Nella simulazione locale a tre
nodi, le quattro unità provvisorie diventano tre confermate. Delle sette
unità totali, due sono locali e due restano destinate al cloud, come in
Java. La simulazione consegna i messaggi direttamente e non effettua
dispatch di traffico. [Verifica a tre nodi](../tools/java-oracles/one-shot-auction/README.md)

La configurazione one-shot valida gli schemi 1 e 2 e pubblica snapshot
immutabili con la revisione attesa e le capacità correnti. La preparazione
dell’epoca legge direttamente lo snapshot. Gli anchor numerici mantengono
i nanosecondi del JSON, che il controller Java può perdere nella conversione
intermedia. [Prove locali e issue Java #324](../tools/java-oracles/one-shot-settings/README.md)


Il codec dell’asta Rust legge e riscrive i batch Java V1 e le sessioni
logiche V2 con limiti di 1 MiB e 1.000 messaggi. Nei test un bid
decodificato raggiunge il motore dell’asta e il duplicato non cambia la
prenotazione. Restano da collegare trasporto, ricevute e attuazione del
piano. [Fixture e comando locale](../tools/java-oracles/one-shot-auction-codec/README.md)


Il buffer dell’asta Rust conserva una ricevuta sul contenuto esatto dei
batch accettati. Una ritrasmissione identica riceve conferma anche dopo
la consegna, finché la finestra e le identità correnti lo consentono.
Le prove locali verificano saturazione, conflitti, sessioni V2 e il
percorso dai byte fino al solutore. La ricezione è ancora chiamata dai
test e richiede il collegamento al coordinatore e al trasporto P2P.
[Prove di ricezione](../tools/java-oracles/one-shot-auction-codec/README.md#ricezione-dei-round)


Il coordinatore Rust collega codec, buffer e motore dell’asta. Dopo
HELLO, ciascuna fase attende sia i batch sia le ricevute di tutti i
peer. Nella simulazione con tre nodi e due round, i venditori
assegnano quattro unità provvisorie al compratore sia con V1 sia con
V2. Il coordinatore arresta l’epoca alla scadenza o a un cambio di
peer. [Prova del coordinatore](testing/one-shot-round-coordinator.md)

Il coordinatore V2 calcola la scadenza dell’asta, l’attivazione e la
scadenza dell’epoca a partire dall’istante monotono di accettazione.
Il budget dell’asta viene limitato dal ritardo di attivazione. I riscontri
READY si chiudono alla scadenza originale dell’epoca. Il confronto con Java
usa etichette UTC nel passato e verifica una durata di cinque secondi e
un nanosecondo.
[Fixture delle scadenze](../tools/java-oracles/one-shot-epoch-timing/README.md)

Nella prova Docker locale, l’attuatore V2 riceve l’asta conclusa e mantiene
il piano pubblicato per il margine di rollover. Il router e le ammissioni
si chiudono dopo al più mezzo periodo o alla fine del margine di drenaggio.
Finché il catalogo possiede le repliche, il successore può riusarle con
gli slot occupati ancora conteggiati. Dopo la scadenza della proprietà
drena e passa per zero repliche prima di pubblicare la nuova capacità.
Resta aperta l’integrazione eseguibile.
[Recupero verificato in locale](testing/one-shot-docker-epoch-resize.md)

Il coordinatore di sessione V2 tiene il piano corrente durante la
negoziazione del successore. Al comando di attivazione ritira il
vecchio router prima di mutare le repliche e conserva il successore
anche se il chiamante viene annullato. La prova locale copre due
epoche e il drenaggio della sessione. Restano da collegare i comandi
HTTP e i trigger automatici.
[Prova di passaggio tra epoche](testing/one-shot-docker-epoch-resize.md)


Le assegnazioni dell’asta passano in consegna alla fase READY/READY_ACK.
Nella simulazione a tre nodi, tre delle quattro unità provvisorie
risultano confermate dopo la risposta del venditore, sia in V1 sia in V2.
Rust corregge il rifiuto atomico delle conferme discordanti nello stesso
batch. Il trasporto, le repliche fisiche e l’instradamento rimangono
da collegare. [Prova di conferma e issue Java #325](../tools/java-oracles/one-shot-readiness/README.md)


Il piano di instradamento one-shot parte dalle repliche osservate e
riserva prima la capacità promessa in ingresso. Nella prova a tre
nodi con previsione di 7,2 richieste/s, il compratore mantiene 2
richieste/s in locale e riduce il cloud da 5,2 a 2,2 dopo aver
confermato 3 richieste/s verso i peer.
[Confronto con il piano Java](../tools/java-oracles/one-shot-routing-plan/README.md)


La lettura Docker one-shot osserva lo stato del runtime e lo lega
allo slot, al provider e alla generazione registrata. Nei test il
piano usa quella lettura reale con Engine e runtime simulati.
Una risposta tardiva della funzione eliminata non contribuisce alla
capacità della funzione registrata con lo stesso nome.
[Prove del provider](testing/one-shot-docker-observation.md)


Il selettore dei percorsi one-shot riproduce l’estrazione pesata Java
e verifica l’incarnazione del peer scelto. Un peer non più attivo
porta una richiesta originale al cloud. Il traffico già inoltrato
può essere ammesso in locale o rifiutato, senza un secondo hop.
[Confronto con il selettore Java](../tools/java-oracles/one-shot-route-picker/README.md)


Il provider Docker ha una pausa reversibile dell’ammissione one-shot,
esercitata nei test con token per l’insieme corrente delle repliche.
Il passaggio tra pausa e riapertura invalida osservazioni in corso.
[Prove di pausa e riapertura](testing/one-shot-docker-admission-pause.md)

Il ridimensionamento Docker one-shot nei test attraversa la coda delle
mutazioni del catalogo e conserva il conteggio desiderato prima
dell’operazione Engine. La coda resta sospesa fino alla pubblicazione
della capacità osservata per la generazione corrente.
[Prove di ridimensionamento per epoca](testing/one-shot-docker-epoch-resize.md)

### Vicini P2P

La rotta `GET /v1/admin/p2p/peers` legge il roster direttamente
dall’owner della selezione quando sono attivi P2P e le sue API
amministrative. La prova su TCP verifica, attraverso il router,
il peer selezionato e il suo ritiro dopo la disconnessione.
Gli intervalli dei test Java one-shot sono accettati tramite
`nanofaas.p2p.ping-interval` e `nanofaas.p2p.ping-timeout`,
con default rispettivamente di 1 e 2 secondi. Il refresh degli
endpoint mantiene la propria cadenza di un secondo.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features p2p-membership-preview --lib runtime_roster_accepts_announced_endpoints_and_removes_departed_peers
```

La tabella Rust applica soglia RTT, mediana su nove campioni,
isteresi e precedenza delle modalità. Un ping tardivo non può
attribuire la latenza del vecchio indirizzo al peer sostitutivo.
La scelta del trasporto e la compatibilità dei cluster misti restano
aperte. [Prova locale e issue Java #326](../tools/java-oracles/p2p-late-ping/README.md)

Il framing TCP privato legge e scrive i frame con il prefisso ScalaCube
e il limite di 2 MiB. Le prove locali riproducono un messaggio applicativo
e una sincronizzazione di membership generati dal codec Java originale.
Il framing conserva il payload opaco. La prova su loopback verifica anche
che Rust decodifichi la richiesta Java e che il codec originale accetti la
risposta con il suo identificatore di correlazione. Restano il lifecycle
nel binario e la prova di membership tra nodi Java e Rust.
[Fixture dell’envelope ScalaCube](../tools/java-oracles/p2p-cluster-envelope/README.md)

L’oracolo Java su loopback verifica aggiunta, richiesta applicativa,
rimozione e sostituzione con una nuova identità sullo stesso indirizzo.
Il join ha esercitato anche sincronizzazione, metadati, gossip e ping
diretto. Una prova separata termina il peer senza shutdown e verifica che sparisca
dalla membership. Restano da riprodurre il ciclo e la rimozione per guasto
fra un peer Java e un peer Rust.
[Prova Java e tipi osservati](../tools/java-oracles/p2p-membership/README.md)
Il codec Rust tipizzato legge e riscrive `sc/membership/sync` e
`sc/membership/syncAck` byte per byte sulle catture Java. Una
controprova con il codec del commit Java fissato passa in entrambe
le direzioni, inclusi riferimenti condivisi e alias Unicode. Il
codec resta nella composizione dei test. Restano il trasporto di
membership e il join misto tra nodi.
Il [test sullo scambio metadata](../tools/java-oracles/p2p-membership/README.md#metadata-correlation-gates-admission)
verifica che Java pubblichi il peer solo dopo la risposta correlata. Il
payload di default è il valore nullo serializzato da ScalaCube. Le
informazioni NanoFaaS viaggiano sul topic applicativo separato.
Il codec Rust tipizzato legge e riscrive byte per byte richiesta e risposta
del join Java. Una prova con il codec Java originale verifica anche una
risposta con dati opachi suddivisi in tre blocchi. Il codec resta nei test.
Una prova locale su loopback usa framing e codec Rust per inviare
sync a un seed Java originale, verificare syncAck e rispondere alla
sua richiesta metadata. Java pubblica il peer Rust all’indirizzo
previsto. Rust chiede i metadata al seed Java e lo pubblica nella
tabella vicini solo dopo la risposta correlata. L’ammissione lascia
una sola richiesta pendente per ID, con capacità limitata e scadenza
monotona. Il componente di bootstrap gestisce sync, ack e metadata in
entrambe le direzioni nelle prove TCP. Come seed, Rust attende i metadata
prima di inviare syncAck con l'istantanea corrente. Sync concorrenti
riusano la richiesta pendente per lo stesso peer. Nelle prove Java/Rust
il trasporto TCP possiede il listener, le connessioni in ingresso e una
coda limitata. Un task di membership pubblica istantanee immutabili dei
peer confermati e passa al seed successivo dopo una scadenza. Entrambe
le prove Java/Rust avviano quel servizio.
L’ammissione applica le relazioni fra namespace di ScalaCube prima di
chiedere i metadata. Il codec del gossip di membership riproduce la
cattura Java e conserva le identità del mittente e dell’origine, i
riferimenti condivisi e le sequenze a 64 bit. Nella prova TCP, la chiusura
esplicita di Rust invia `LEAVING` e fa emettere `REMOVED` al seed Java.
Restano la composizione pubblica e lo scambio dei messaggi applicativi. La precedenza dei record con lo stesso ID
coincide con ScalaCube in 420 confronti, comprese le incarnazioni ai limiti
del tipo. Il servizio nei test risponde al ping ScalaCube con
`DEST_OK` per l'identità corrente e `DEST_GONE` per un'identità
precedente allo stesso indirizzo. L'oracolo Java verifica entrambi gli
esiti sul TCP. La variante `pingReq` usa lo stesso codec e il servizio
inoltra la richiesta e l’ack correlato, verificati con richiedente e
destinatario Java. Il relay mantiene uno stato limitato con scadenza
nel tempo utile del probe indiretto. Il servizio nei test avvia un
probe ogni secondo con 500 ms per la fase diretta. Al timeout passa
fino a tre relay e conserva la correlazione. Un `DEST_GONE`
confermato rimuove il record dell’identità precedente. Un peer sospetto
resta visibile fino alla scadenza usata da ScalaCube. Se risponde prima,
uno scambio SYNC consente al peer di aumentare la propria incarnazione.
La conferma dei relativi metadata annulla la scadenza. La perdita di un
peer Java è verificata sul TCP locale nello stesso task usato dall’anteprima del binario.
[Scadenza e recupero dei peer](../tools/java-oracles/p2p-membership/README.md#failure-suspicion-and-recovery)

La sincronizzazione periodica usa un solo destinatario ogni tre secondi
tra seed configurati e peer confermati. Riusa la finestra esistente per
correlare le risposte e salta i giri che non può inviare. Nella prova mista
Rust scopre un seed Java avviato dopo il primo tentativo senza risposta.
[Prova di riallineamento](../tools/java-oracles/p2p-membership/README.md#periodic-sync)

Il gossip in ingresso riusa l’ammissione tramite metadata e il timer
del failure detector. Un peer Java che esce in modo ordinato scompare
subito dalla vista dei consumer anche se il servizio conserva il record
di protocollo fino alla scadenza.
[Prova di uscita ordinata](../tools/java-oracles/p2p-membership/README.md#incoming-membership-gossip)

Il relay inoltra le transizioni `SUSPECT`, `LEAVING` e `DEAD` che ha
applicato a peer confermati. L’origine e la sequenza rimangono nel
frame inoltrato. Una prova a tre servizi Rust osserva l’uscita anche dal
nodo a cui il mittente non ha inviato l’annuncio direttamente.
[Prova a tre nodi](../tools/java-oracles/p2p-membership/README.md#membership-gossip-relay)

I round periodici diffondono le ammissioni confermate, le refutazioni
e le transizioni prodotte dal failure detector. Ogni round parte ogni
200 ms quando c’è lavoro e seleziona fino a tre peer. La coda conserva
un aggiornamento recente per identità entro il limite della membership
e riusa le connessioni già limitate dal task.
[Prova della diffusione periodica](../tools/java-oracles/p2p-membership/README.md#originated-membership-gossip)

Il binario privato `p2p-membership-preview` avvia il task dal normale
lifecycle del server quando `nanofaas.p2p.enabled` è attivo. La prova
locale usa un seed Java, verifica la porta fissa e quella effimera e
aspetta l’annuncio all’arresto.
[Anteprima del binario](../tools/java-oracles/p2p-membership/README.md#local-binary-membership-preview)

Il collector NodeInformation è verificato sul catalogo e sui contatori
Rust e riusa l’inventario Kubernetes quando la categoria è condivisa.
La proiezione delle funzioni include nome, modalità effettiva, immagine
e backend. Le categorie disabilitate non interrogano le rispettive fonti.
La preview privata espone la cache locale con `GET /v1/admin/p2p/information`
sul listener API quando partecipazione e amministrazione sono entrambe attive.
Le categorie si aggiornano in background. Un peer ammesso può già leggere
la stessa cache sul topic `nanofaas.node-info.v1`, come verificato con un
membro Java. La preview interroga ora i vicini selezionati ogni cinque
secondi e serve le osservazioni da cache su
`GET /v1/admin/p2p/peers/{id}/information`. Il polling concorrente è limitato
a quattro richieste. Una risposta perde validità quando cambia
l'attivazione del peer e risulta scaduta dopo 15 secondi. Il selettore
usa i limiti e le modalità lette dal file. La preview misura i peer
confermati, anche quando il filtro RTT li rende inattivi. Il monitor
riusa Vivaldi e i valori iniziali del file. Il binario usa intervallo
e timeout dei ping configurati all’avvio. Restano da integrare il
salvataggio dei campioni e delle coordinate aggiornate, le mutazioni
amministrative e le prove pubbliche di offload tra peer.
[Prove del collector](../tools/java-oracles/p2p-node-information/README.md#local-collector)

Il servizio P2P scambia gli annunci `nanofaas.endpoint.v1` con i vicini
selezionati. Il roster interno conserva identità d’avvio e URI del peer
per 15 secondi e rimuove le osservazioni quando il peer viene sostituito.
L’offload deve ancora usare il roster durante la composizione.
[Prove degli annunci](../tools/java-oracles/p2p-endpoint/README.md)

L’anteprima carica `nanofaas.p2p.state-file` quando la membership è attiva.
L’identità riparte dal file salvo override esplicito, e gli indirizzi
salvati si aggiungono ai seed di configurazione. Il writer riusa la
sostituzione atomica e salva soltanto l’ultimo snapshot disponibile
ogni cinque secondi o alla chiusura. La prova locale riavvia Rust senza
seed CLI e verifica l’ingresso nello stesso cluster Java.
[Prova di riavvio](../tools/java-oracles/p2p-membership/README.md#membership-state-and-restart)

Le impostazioni P2P nei test applicano gli override come patch atomiche.
Il valore `null` rimuove un limite e viene conservato quando si
serializzano gli override. Una latenza positiva ma non finita viene
rifiutata prima che la patch tocchi altri campi.
[Riproduzione Java #334](../tools/java-oracles/p2p-finite-latency/README.md)

L’[API di configurazione P2P](../tools/java-oracles/p2p-membership/README.md#change-the-effective-configuration)
espone impostazioni effettive e override caricati. Il `PATCH /config`
valida l’intera richiesta prima di pubblicare i limiti nel roster e le
preferenze di condivisione nella cache. La disattivazione rimuove subito
i dati serviti e scarta le raccolte precedenti anche dopo una riattivazione.
La prova con due processi verifica il rifiuto atomico, la proiezione
immediata, il valore `null` esplicito e il recupero con PATCH e PUT
concorrenti seguiti da un arresto ordinato.

Per `PUT /v1/admin/p2p/peers/{id}` la decisione è conservare la semantica
Java. Gli override possono essere impostati anche per peer non ancora
conosciuti e crescono senza un tetto numerico. La capacità della
membership resta indipendente dal numero di override. Il writer
esistente continua a validare il file entro 4 MiB. La prova di
accettazione esercita più di 16 override, `AUTO` come rimozione e il
recupero dopo un arresto ordinato.

La [DELETE degli override](../tools/java-oracles/p2p-membership/README.md#clear-runtime-overrides)
ripristina i limiti, la condivisione e le modalità dei peer configurate
dall’operatore. Il roster pubblica il risultato prima della risposta e
fornisce al writer gli aggiornamenti di entrambe le mappe nell’ordine
delle mutazioni. La prova locale conserva un PUT successivo alla DELETE
e verifica che un vecchio override per un peer sconosciuto non riappaia
dopo il riavvio.

La persistenza P2P legge il formato YAML Java `config` e `state` con
un limite di 4 MiB. Scrive attraverso lo stesso passaggio atomico
del catalogo e conserva una copia esatta del file corrotto prima
di sostituirlo. All’avvio legge il solo percorso configurato.
La [transizione interna di isolamento e rientro](../tools/java-oracles/p2p-membership/README.md#isolation-and-reentry)
conserva l’indirizzo ma scarta i frame della sessione precedente. Le
prove locali coprono la cancellazione di una richiesta in corso, il
rientro dopo la rilevazione del guasto e la chiusura senza annuncio.

La [transizione interna `LEFT`](../tools/java-oracles/p2p-membership/README.md#voluntary-departure)
annuncia la partenza e chiude il listener. Un tentativo di rientro con la
porta occupata lascia il nodo in `LEFT`. Il rientro successivo conserva
indirizzo, client e handler. La prova del passaggio da `ISOLATED` a
`LEFT` osserva il nuovo `SYNC` prima dell’annuncio `LEAVING`.

Gli endpoint amministrativi `GET` e `PUT /v1/admin/p2p/state` espongono
lo stato di partecipazione. In `ISOLATED`, il roster conserva i peer
conosciuti e li presenta come inattivi anche nelle informazioni remote.
In `LEFT`, il roster si svuota e un errore di riapertura restituisce
HTTP 409. La ricetta P2P abilita il runtime di membership e include
le operazioni amministrative nell’OpenAPI statica.
[Riproduzione Java #335](../tools/java-oracles/p2p-state-temp-cleanup/README.md)

Il codec delle misure P2P, per ora nei test, conserva i 32 byte
big-endian di Java e scarta risposte con dimensioni, coordinate o
errore fuori specifica prima di applicare la misura.

Il calcolo Vivaldi nei test aggiorna posizione ed errore nello stesso
passaggio. L’oracolo Java conferma i bit di un aggiornamento con direzione
misurata. La convergenza di tre nodi e la separazione tra nodi coincidenti
sono verificate con fixture indipendenti dal trasporto.

La risposta del ping passa ora dal codec alla tabella con il ticket di
membership acquisito prima della richiesta. Solo una risposta accettata
aggiorna Vivaldi. Un timeout aggiorna la finestra RTT senza cambiare le
coordinate. La prova locale copre sostituzione del peer e isolamento.

La risoluzione di avvio, verificata nei test, applica gli override salvati
dopo la configurazione applicativa e il file YAML. Se i limiti del file
sono invalidi ripristina la coppia applicativa e conserva le preferenze
di condivisione valide. Rimuove i duplicati dagli indirizzi seed mantenendo
l’ordine di Java e genera l’identità solo quando manca in entrambe le fonti.
