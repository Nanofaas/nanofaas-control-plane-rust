# Design del porting NanoFaaS Rust

Data: 2026-12-01. Stato: riferimento operativo revisionato. L'utente ha confermato la delega a Codex e richiesto di continuare senza fermarsi ai normali checkpoint di pianificazione.

## Obiettivo e perimetro

Produrre una piattaforma FaaS utilizzabile sull'edge, riducendo sensibilmente l'ingombro rispetto all'eseguibile di circa 150 MB e alle centinaia di MB di RAM riferiti dall'utente. Questi numeri descrivono il problema, non sono una baseline misurata in questa sessione.

Il porting comprende core, CLI, tutti i 13 moduli, configurazione, osservabilità, composizione OpenAPI, distribuzione e integrazione con gli SDK esistenti. Gli SDK non vanno modificati. Anche NanoLab e il plugin Gradle restano intatti: eventuali integrazioni nuove si progettano nel repository Rust e si verificano contro i loro contratti.

La parità riguarda il comportamento pubblico, non classi Spring, thread Java o dettagli del garbage collector. Non si aggiungono autenticazione, alta disponibilità, un database esterno o un sistema di plugin dinamici. Restano il singolo control plane, il catalogo persistente e lo stato delle esecuzioni volatile.

## Approcci considerati

1. Traduzione classe per classe: preserva una struttura riconoscibile, ma trasferisce in Rust astrazioni e vincoli della JVM. Scartata.
2. Riscrittura completa prima della verifica: permette libertà progettuale ma rinvia le prove di compatibilità e footprint. Scartata.
3. Porting incrementale guidato dai contratti: ogni incremento esegue un percorso reale, esplicita ciò che manca e misura il costo. Scelto da Codex nell'ambito della delega architetturale dell'utente.

## Baseline e gestione delle modifiche upstream

Baseline iniziale Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. I percorsi di riferimento sotto sono relativi al repository Java. Le modifiche locali ai report di performance non fanno parte della baseline e non vanno toccate.

L'utente segnala una CI in corso per il caricamento dei moduli Fabric8. Prima della milestone Kubernetes si esaminano commit e diff risultanti: si classifica la modifica come build Java, comportamento pubblico o entrambi. Solo una decisione registrata aggiorna la baseline e i relativi fixture. Non si modifica né si riavvia quella CI per questo porting.

Fonte primaria: sorgenti e test al commit fissato; OpenAPI e documentazione completano il contratto. Una discordanza tra codice, test e specifica diventa una decisione documentata: non si assume automaticamente che sia un comportamento da correggere durante il porting.

Aggiornamento del 2026-12-03: dopo il pull autorizzato dall'utente, il lavoro
sui provider M4 usa `8a681ff4a83badd28f8350f68f227737e8cb5ce8`, secondo la
[revisione circoscritta](../../reviews/2026-12-03-provider-source-update.md).
Le prove e i contratti già accettati mantengono i propri riferimenti originali.

## Footprint e criterio economico

Le cifre iniziali di 20 MiB per il binario core, 30 MiB RSS a riposo e 64 MiB RSS sotto carico sono **riferimenti esplorativi, non gate di accettazione**. L'utente ha esplicitamente chiesto di evitare obiettivi irrealistici e accanimento nell'ottimizzazione.

Dopo M1 si fissano budget realistici separati per core e profili con moduli. Si misurano binario, librerie dinamiche richieste, immagine distribuita, RSS, picco, CPU, throughput e latenza. Ridurre il file eseguibile spostando dipendenze in librerie condivise non costituisce da solo un miglioramento.

Sono invece vincolanti strutture e attività con limiti espliciti, rilascio delle risorse e assenza di crescita progressiva spiegata da una perdita. RSS che non torna esattamente al valore iniziale non prova da sola una perdita: si confrontano anche proprietari vivi, byte contabilizzati e plateau su cicli ripetuti.

Se una misura delude: identificare il costo dominante, provare una modifica circoscritta, confrontare con il caso precedente, poi decidere se proseguire o rivedere il budget. Niente allocator custom, unsafe o framework propri per inseguire pochi MiB senza evidenza. Nessuna scadenza inventata prima di una prima consegna misurata.

## Struttura Rust

Workspace iniziale con `crates/protocol`, `crates/control-plane` e, quando serve alla prima CLI, `crates/cli`. `protocol` contiene solo tipi e conversioni condivisi, non dipende dal server. `control-plane` espone una libreria testabile e il binario `nanofaas-control-plane`; la CLI produce `nanofaas`. Il tooling di build vive in `xtask` quando la composizione lo richiede e non entra nel processo server.

I moduli partono come moduli Rust interni con feature e dipendenze opzionali. Una crate separata si introduce quando rende verificabile un confine reale o isola una dipendenza pesante; non si genera preventivamente una crate per ogni modulo o una replica della SPI Java.

Tokio, Axum, Serde e un client HTTP asincrono sono la prima scelta da verificare: esistono già nell'SDK Rust, che rimane in sola lettura. Versioni esatte, MSRV e feature si fissano con un lockfile dopo la verifica della toolchain; non si promette compatibilità con Rust 1.85 solo perché lo dichiara lo SDK. CLI, YAML e tooling non devono trascinare dipendenze nel server tramite un'onnicomprensiva libreria comune.

Runtime Tokio inizialmente a un worker per il profilo edge, con test di confronto prima di renderlo un vincolo. I/O bloccante del catalogo e chiamate provider bloccanti restano fuori dal loop asincrono. Pool, task e code hanno limiti dichiarati. HTTPS esterno resta nel perimetro; il profilo misurato dichiara se include TLS e non lo rimuove per migliorare artificialmente il risultato.

Release: confrontare ottimizzazione standard e per dimensione, LTO e stripping; nessuna compressione UPX. La scelta finale di panic strategy e allocator è motivata da comportamento di arresto e misure, non da supposizioni.

## Moduli e sostituzione di Gradle

Cargo compila e testa Rust. Il plugin Gradle Java non viene portato meccanicamente e non viene modificato. La build Rust non richiede Gradle; Gradle resta utilizzabile per costruire funzioni e servizi Java invariati quando una distribuzione li include.

Le feature di Cargo sono additive; la selezione della distribuzione deve invece essere esatta. Il comando di composizione valida prima la lista richiesta e poi invoca Cargo con `--no-default-features` e una lista esplicita. Non abilita dipendenze funzionali mancanti silenziosamente. Controlli di compilazione impediscono anche alle invocazioni Cargo dirette di produrre combinazioni invalide. Un manifest dell'artefatto registra le feature effettive e deve corrispondere alla selezione richiesta.

`default = []` è una decisione edge esplicita, diversa dalla distribuzione Java predefinita. Il preset `java-default` conserva la selezione dei descrittori Java; `core` è vuoto. I preset non sostituiscono la verifica delle feature effettive. Non usare `--all-features` come comando universale di CI, perché abilita provider incompatibili. Il core ammette zero provider; un artefatto ne ammette al massimo uno.

La selezione dei moduli (`core`, `java-default` o lista esatta) e il profilo di configurazione (`compat`, `edge`) sono assi indipendenti. `compat` non abilita moduli. Il confronto M1 ammesso è Java core senza queue/provider contro Rust core, entrambi con retry 0, stesso timeout, limiti, TLS e workload; se questo Java non è eseguibile localmente si pubblicano solo misure Rust assolute. Nessun confronto percentuale tra Rust core e Java con i moduli predefiniti.

| Modulo | Default Java | Vincoli verificati nei descrittori | Milestone |
|---|---|---|---|
| async-queue | sì | nessuno | M3 |
| sync-queue | sì | nessuno | M3 |
| autoscaler | sì | almeno una delle due queue | M3 |
| concurrency-control | sì | almeno una delle due queue | M3 |
| runtime-config | sì | nessuno | M5 |
| offload | sì | nessuno | M5 |
| build-metadata | sì | nessuno | M1 minimo, M5 completo |
| k8s-deployment-provider | sì | conflitto con gli altri due provider | M4 |
| container-deployment-provider | no | conflitto con gli altri due provider | M4 |
| containerd-deployment-provider | no | conflitto con gli altri due provider | M4 |
| forecasting | no | integrazione debole con runtime-config | M5 |
| forecasting-wasm | no | richiede forecasting | M5 |
| p2p-discovery | no | nessuno | M5 |

La composizione riusa il formato dei descrittori esistenti come dato di riferimento; non serve generare router o introdurre un secondo linguaggio di moduli. Un test confronta dipendenze, conflitti, preset e superficie OpenAPI. I profili validi vengono compilati separatamente per rilevare attivazioni accidentali dovute all'unificazione delle feature.

I descrittori vengono copiati e fissati con commit/hash in `tests/composition/descriptors/`; il tooling Rust legge questa copia versionata e non richiede un checkout Java per funzionare. Il checkout Java serve solo al controllo della provenienza. Il manifest dell'artefatto registra separatamente moduli richiesti, moduli effettivi e feature delle dipendenze: queste ultime non sono moduli e non entrano nel confronto di uguaglianza.

## Ricette e distribuzione

Le ricette v1/v2 esistenti continuano a significare build Java: `jvm` e le opzioni GraalVM non vengono reinterpretate come opzioni Rust. In M6 si definisce uno schema Rust esplicito, con conversione che produce un nuovo file e diagnostica i campi non trasferibili. Non si assegna una nuova versione allo schema ufficiale del plugin senza coordinamento upstream.

Il driver Rust mantiene le responsabilità necessarie: elenco componenti, validazione senza Docker, selezione moduli, composizione OpenAPI, assembly, immagini e report di distribuzione. Assembly e pubblicazione rimangono separati; test e benchmark non pubblicano immagini. La CLI di servizio non deve incorporare il driver di build se non richiesto dai comandi pubblici esistenti.

Per funzioni Java la ricetta può invocare un checkout Java esplicito e fissato; per gli altri SDK usa i Dockerfile invariati. Nessuna dipendenza implicita dal percorso di casa dello sviluppatore. Schema e campi di `distribution.json` si confrontano con NanoLab prima di dichiarare compatibilità. Pulizia delle directory, marker di proprietà e protezioni dei percorsi sono parte del contratto da conservare.

## Compatibilità del core e memoria

Scostamento approvato dall'utente il 2026-12-01: le chiavi della mappa `headers` nel JSON di risposta sono normalizzate in minuscolo; Java conserva la grafia ricevuta. I valori rimangono invariati e i nomi degli header HTTP mantengono il normale confronto senza distinzione di maiuscole. Gli SDK non vengono modificati. Le fixture Java conservano l'oracolo originale; le aspettative Rust per questa differenza sono esplicite e verificate, non ottenute rendendo tutto il confronto JSON case-insensitive. Questa decisione non è un limite temporaneo M1.

- L'invocazione trasporta `input`, `metadata` e header filtrati; gli header inviati nel body dal chiamante non prevalgono sul trasporto. Si preservano envelope, stato HTTP, marker di stato deciso dalla funzione, JSON/testo/binario e base64.
- Un timeout del waiter (`X-Timeout-Ms`) produce 408 per quel chiamante e non conclude automaticamente l'esecuzione condivisa. Timeout dell'upstream e degli attempt restano distinti; callback tardive o duplicate non rilasciano due volte risorse e non completano l'epoch errata.
- Esecuzioni vive, outcome archiviati e chiavi di idempotenza hanno proprietari e budget distinti. Evizione del risultato non deve consentire un nuovo dispatch della stessa chiave: la tombstone può richiedere 410. Nessun clone del payload per ogni waiter o retry.
- Limiti di corpo, profondità e complessità JSON, input trattenuto, output, chiavi, waiter, connessioni e task vanno verificati anche sui percorsi di errore. Un limite all'esecuzione non autorizza buffer di rete o attese non limitati altrove.
- Il catalogo conserva atomicità, recupero, pending removal e metadata necessari a riprendere operazioni fallite. Non si dichiara una funzione cancellata finché rimangono risorse di cui si è proprietari.
- `LOCAL` conserva le capacità documentate di test/in-process, non carica bytecode Java. Il mapping degli handler integrati viene inventariato in M2; gli handler Java arbitrari non diventano compatibili per magia.
- Il profilo `compat` mantiene i default applicativi Java. Il profilo `edge` dichiara limiti inferiori in una configurazione esplicita dopo M1; non cambia di nascosto retry, timeout o semantica degli errori. I confronti Java/Rust usano gli stessi limiti.

Fonti da tradurre in test: `InvocationController.java`, `ExternalDispatcher.java`, `InvocationResponseMapper.java`, `FunctionSpecResolver.java`, `FunctionCatalog.java`, `FunctionService.java`; `ExecutionStore.java` e `IdempotencyStore.java` nella libreria `execution-runtime`; `sdks/runtime-contract/`; `openapi/core.yaml` e frammenti dei moduli.

### Limiti espliciti della prima slice M1

M1 è un artefatto sperimentale, non una release sostitutiva. Richiede il flag `--experimental-in-memory`; senza il flag il processo termina con errore prima di aprire porte. Il catalogo è volatile e l'avvio lo dichiara. Una configurazione di persistenza non ancora supportata è rifiutata, non ignorata. M2 elimina questa limitazione introducendo il catalogo durevole.

Le fixture conservano l'aspettativa Java; gli scostamenti M1 sono registrati separatamente e non riscrivono l'oracolo. Per una richiesta altrimenti valida, le capacità escluse sono rifiutate prima di ammettere esecuzioni o chiamare l'upstream:

| Caso M1 | Comportamento temporaneo |
|---|---|
| Registrazione non EXTERNAL, compreso modo omesso che risolve a DEPLOYMENT | 501, `PORTING_CAPABILITY_UNAVAILABLE` |
| `maxRetries` effettivo maggiore di 0, compreso default Java 3 | 501, stesso codice; la slice richiede `maxRetries: 0` esplicito |
| Header Idempotency-Key presente su invoke, anche vuoto | 501, stesso codice; nessun dispatch |
| Callback internal complete | 501, stesso codice; nessuna mutazione |
| Enqueue senza async-queue | 501 con body vuoto, come Java |
| Configurazione persistente o altra opzione runtime non supportata | Errore di avvio, nessuna porta aperta |

Il body sperimentale è `{"error":"PORTING_CAPABILITY_UNAVAILABLE","message":"Capability unavailable in experimental M1","capability":"<id>"}` con ID rispettivamente `execution-mode`, `retry`, `idempotency`, `callback`. Gli errori di validazione delle richieste malformate rimangono distinti; questi rifiuti riguardano richieste valide che richiedono capacità non implementate. Non si aggiunge questo codice alla specifica Java.

## Configurazione e osservabilità

Preservare porte API 8080 e management 8081, `/actuator/health`, probe readiness/liveness e `/actuator/prometheus` secondo configurazione attuale; non sostituirli con `/healthz`. `/openapi.yaml` descrive solo i moduli realmente compilati.

M1 serve `/openapi.yaml` come sottoinsieme versionato del contratto core fissato, con le sole operazioni implementate o esplicitamente rifiutate nella tabella M1 e con gli scostamenti sperimentali annotati. Un test confronta metodo/path dichiarati con l'inventario delle route HTTP, escludendo esplicitamente le route management dal documento API. Ogni modulo aggiunge il proprio frammento quando viene implementato; M6 consolida il processo, non rimanda tutta la composizione.

Inventariare chiavi `nanofaas.*`, variabili d'ambiente e precedenze prima di implementarle. Chiavi applicative mantengono significato; impostazioni Spring/JVM prive di equivalente vengono rifiutate o diagnosticate esplicitamente nel processo di migrazione. Non emulare tutta la configurazione Spring.

Metriche operative e logging devono conservare nomi, label e correlazioni usati dai consumer; metriche JVM/GC non sono simulate in Rust. La tabella di migrazione distingue metriche applicative da metriche del runtime. Cardinalità limitata e rimozione delle serie dopo drain sono parte della gestione memoria.

## Test esclusivamente locali

Non creare VM. Il server, i fake upstream, il generatore di carico e i test girano localmente. Il server DeepSeek remoto serve solo inferenza, non è un ambiente di test applicativo.

Livelli di prova distinti: unit test; test HTTP sul processo reale; confronto Java/Rust quando la toolchain Java è disponibile; compatibilità con SDK invariati eseguibili; integrazione container solo con daemon disponibile. Il provider Kubernetes ha test su API simulata; un cluster locale già disponibile può aggiungere una prova reale, ma mock e compilazione non la sostituiscono. Non creare un cluster o infrastruttura come effetto implicito dei test.

La mancata disponibilità di Java, SDK runtime, Docker, containerd o Kubernetes è una limitazione dichiarata per quella verifica, non un test passato. Prima della prima implementazione verificare compilatore/linker, toolchain Rust, strumenti di misura e runtime disponibili. Installazioni eventuali si limitano agli strumenti necessari.

### Protocollo iniziale di misura

Misurare la release locale sulla stessa macchina, registrando CPU, RAM, OS, target, toolchain, commit, lockfile, feature, configurazione, TLS, log e hash dell'artefatto. Tre ripetizioni, risultati grezzi e mediana; CPU e RSS degli altri processi vengono riportati separatamente. Non confrontare architetture o workload diversi come se fossero equivalenti.

1. Avvio: tempo fino alla readiness; riposo per 60 secondi, RSS campionata ogni 100 ms.
2. Workload nominale iniziale: una funzione EXTERNAL loopback, ritardo deterministico 5 ms, body JSON 1 KiB e risultato 1 KiB, 100 richieste/s per 10 minuti, massimo 16 richieste client contemporanee, concorrenza funzione 16, retry 0 esplicitamente configurato. Si registrano richieste offerte, realmente inviate, completate e rifiutate; impossibilità di sostenere il rate rende il confronto inconclusivo, non più leggero.
3. Stress separato: upstream lento, disconnessioni, payload vicino al limite, chiavi ripetute/uniche e saturazione deliberata. Verificare rifiuti previsti, byte e proprietari vivi, assenza di code illimitate.
4. Cinque cicli carico/drain con TTL del test dichiarate e uguali nei confronti; attendere scadenza dei proprietari e delle cache configurate. Misurare il plateau dopo warmup senza pretendere che l'allocator restituisca ogni pagina.

In M1 le prove nominali e di memoria riguardano richieste senza chiavi e retry 0; i casi idempotenti vengono verificati come rifiuti senza dispatch. Il carico idempotente completo e il relativo drain vengono eseguiti da M2. La retention minima M1 ha già limiti in byte e TTL dichiarate: non è ammesso rinviare ogni limite della mappa risultati a M2.

Il report riceve un manifest dell'artefatto, non prova a dedurre feature e provenienza da un binario arbitrario. Include richieste offerte/inviate/completate/rifiutate, errori e richieste residue, picco campionato e VmHWM distinti, dipendenze dinamiche e relativo ingombro. Senza immagine costruita, la dimensione immagine è `null` con motivo, non zero. Run con rate non sostenuto o metadati insufficienti sono marcati inconclusivi.

RSS è specifica di Linux nel primo harness (`/proc`); un altro OS richiede un adattatore esplicito. Il picco osservato per campionamento e il massimo del kernel vanno distinti. Una soglia di regressione si stabilisce dopo avere misurato variabilità e baseline, non prima.

## Processo di consegna

Codex assegna a DeepSeek un solo incremento implementabile con riferimenti, file autorizzati, test e non-obiettivi. Effort richiesto esplicitamente: `xhigh`; verificare il parametro nel transcript, senza assumere come il server lo interpreta internamente. Sessioni mirate per milestone; evitare resume enormi per domande banali.

DeepSeek restituisce diff, test eseguiti, risultati e limiti. Codex legge il codice, esegue verifiche indipendenti e aggiorna la roadmap. Nessuna milestone passa soltanto perché l'agente dichiara successo. Costi e tempi del launcher non vanno stimati come prezzi reali dal contatore Claude per un modello non riconosciuto.

Le decisioni strategiche sono delegate a Codex. L'utente viene coinvolto per cambiamenti di obiettivo, incompatibilità pubbliche sostanziali o spese/infrastruttura nuove; non per ogni libreria o dettaglio interno.

## Riferimenti Cargo verificati

Le feature sono additive e possono essere unificate tra dipendenze: [Cargo features](https://doc.rust-lang.org/cargo/reference/features.html), [dependency resolution](https://doc.rust-lang.org/cargo/reference/resolver.html). I profili di compilazione vanno scelti con misure: [Cargo profiles](https://doc.rust-lang.org/cargo/reference/profiles.html).
