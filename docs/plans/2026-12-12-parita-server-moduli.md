# Parità server dei moduli NanoFaaS

Chi mantiene NanoFaaS Rust deve poter individuare la logica server di ciascun modulo e verificare che abbia le responsabilità previste in Java. Il plugin Gradle verificherà il core e i soli moduli scelti dalla ricetta. La matrice CI documenterà la parità di tutti i 13 moduli ufficiali.

## Ambito

- Confrontare le responsabilità server dei 13 moduli Java con le implementazioni Rust, includendo i confini con il core e il runtime condiviso.
- Partire dal caso `async_queue`. Al commit Rust `33a46c4` la directory contiene CLI, descrittore e OpenAPI. La strategia per funzione e la registrazione risiedono in `execution_runtime`.
- Pianificare gli interventi, le dipendenze e le verifiche per modulo. Distinguere le prove di comportamento HTTP dalle prove sulla collocazione della logica server.

## Decisioni

- **Un crate per modulo.** Ogni modulo selezionabile ha un solo `Cargo.toml` nella propria radice. La migrazione riguarda i 13 moduli attuali. La build di una ricetta non richiede un inventario completo. Non c’è un limite numerico ai crate del workspace.
- **Struttura comune.** Le directory `api/`, `src/` e `cli/` sono sorelle nella radice di ogni modulo. Le feature Cargo e i controlli del plugin separano i contratti, il server e il client.
- **Core suddiviso in più crate.** Cargo separa i contratti condivisi, il runtime di esecuzione e i servizi fondamentali. Il binario `control-plane` assembla le implementazioni richieste dalla ricetta.
- **Scheduler dedicato.** Un crate di supporto separato contiene il motore condiviso e il worker. Si attiva con almeno una coda e non aggiunge una voce selezionabile alla ricetta.
- **Verifica per ricetta.** A ogni build il plugin verifica il core e soltanto i moduli selezionati, anche per i controlli strutturali. Un modulo escluso può mancare dal checkout o trovarsi su una sorgente remota. La sua assenza, un suo errore o l’indisponibilità della sua sorgente non devono bloccare la ricetta.
- **Origini nella ricetta.** La ricetta dichiara direttamente le sorgenti dei moduli Rust, senza un catalogo separato. Supportare percorsi locali, Git e registry Cargo pubblici e privati. Verificare il contenuto risolto, inclusi i test del modulo.
- **Versione dei moduli.** Tutti i moduli ufficiali NanoFaaS seguono la versione e il ciclo di rilascio del core. I moduli esterni possono avere una versione propria. La regola dipende da chi mantiene il modulo e vale per tutte le sorgenti.
- **Identità e provenienza.** Un modulo esterno può avere lo stesso nome di uno interno. La sorgente esplicita distingue le due identità. Il nome da solo non conferisce al modulo esterno lo stato di modulo ufficiale.
- **Composizione governata dai vincoli.** Dopo aver identificato i moduli selezionati, il plugin applica le regole di composizione per stabilire quali implementazioni possono essere compilate e caricate insieme. Due moduli omonimi di origine diversa seguono le stesse regole degli altri moduli.
- **Dipendenze esplicite.** I vincoli indicano i moduli ammessi. Implementare la stessa interfaccia non soddisfa automaticamente un vincolo. Chi vuole integrare una nuova coda può modificare la dipendenza in un proprio ramo di `autoscaler` e selezionare quella variante nella ricetta.
- **Versioni esatte nella ricetta.** Per cambiare la versione di un modulo esterno occorre modificare la ricetta. Il plugin deve verificare la corrispondenza con la versione effettivamente ottenuta. L’intervallo dichiarato dal modulo riguarda la compatibilità con il core.
- **Test nei moduli.** Ogni modulo possiede i test della propria API, della logica server e dell’estensione CLI, inclusi i casi di API vuota e CLI no-op.
- **Test su infrastruttura reale.** NanoLab gestisce separatamente i test end-to-end. Il plugin esegue a ogni build le prove unitarie, architetturali e di integrazione del core e dei moduli selezionati.

## Casi da verificare

- Nel caso delle code, distinguere le strategie dei due moduli dal motore comune. Verificare le quattro combinazioni di async e sync, inclusi il comportamento di `:enqueue` e la selezione della strategia.
- Le sette estensioni CLI esistenti coprono i comandi previsti oggi. Sei selezioni non aggiungono comandi propri. In Java `async-queue` e `forecasting-wasm` non definiscono tipi API propri.

## Contratto obbligatorio per modulo

Le tre sezioni sono obbligatorie. Una sezione mancante è un errore.

- **API.** La sezione può essere vuota quando il modulo non espone tipi propri.
- **Implementazione server.** Ogni modulo selezionato deve fornire la propria funzionalità. Un’implementazione no-op è vietata.
- **CLI.** La sezione può essere no-op quando il modulo non offre estensioni. In tal caso la registrazione deve lasciare invariata la CLI.

Si propone di dichiarare esplicitamente le sezioni inattive nel descrittore e controllarne la coerenza tramite il plugin.

| Sezione | Esempio | Verifica proposta |
| --- | --- | --- |
| API senza tipi propri | `async-queue` | La sezione compila senza introdurre tipi artificiali. La strategia usa il contratto condiviso del runtime. |
| CLI no-op | `autoscaler` | La sezione compila e non aggiunge comandi, opzioni o modifiche ai comandi esistenti. |
| Logica server | `async-queue` | Il modulo deve fornire e registrare la strategia per funzione. Un test di selezione deve fallire se manca. |

La sola compilazione non dimostra che la logica esista. Anche un’estensione senza nuovi comandi può essere attiva, come la diagnostica di `sync-queue` su `invoke`.

## Struttura del modulo e confini di compilazione

| Posizione nel modulo | Responsabilità | Verifica proposta |
| --- | --- | --- |
| `api/` | Contratti pubblici | Compilare i soli contratti senza dipendenze dal server o dalla CLI. |
| `src/` | Implementazione server | Abilitare la logica della ricetta senza dipendenze dal client. |
| `cli/` | Estensione del client | Compilare il client separatamente ed escludere la logica server. |
| `tests/` | Prove di contratto e integrazione del modulo | Verificare che siano distribuite con il modulo e vengano eseguite quando è selezionato. |

In Java, `platform/modules/forecasting/api/build.gradle` definisce una libreria autonoma. In Rust lo stesso crate espone i contratti e, se richiesta, l’implementazione. Si propone di rendere esplicita l’attivazione delle feature server e CLI e di verificare separatamente i grafi di dipendenze dei due artefatti.

**Prova di isolamento proposta.** Offload ha una dipendenza debole da forecasting. Con il solo offload la build deve riuscire anche se forecasting è assente. Se il codice ha bisogno di un tipo comune, occorre collocarlo tra i contratti condivisi oppure attivare l’integrazione solo quando entrambe le selezioni sono presenti. Con entrambi i moduli attivi, Cargo può unificare le feature. Il plugin deve verificare anche gli import fra moduli e respingere un accesso diretto ai dettagli del server forecasting. Una prova negativa deve mostrare che il controllo intercetta la violazione.

## Core e composizione del server

Il core è suddiviso in più crate. Questa è la ripartizione proposta. I nomi sono indicativi.

| Crate | Responsabilità | Confine da verificare |
| --- | --- | --- |
| `core-api` | Contratti di estensione, inclusi quelli di esecuzione e scheduling | Non importa servizi concreti, moduli opzionali o il binario. |
| `execution-runtime` | Stato delle esecuzioni, capacità, completamento e rilascio delle risorse | Mantiene invocazione diretta e retry disponibili anche senza code. |
| `scheduler` | Motore, lavoro in attesa e worker condiviso | Usa i contratti comuni. Non dipende dalle implementazioni di `async-queue` e `sync-queue`. |
| `core-services` | Catalogo, configurazione, invocazione e servizi HTTP comuni | Usa i contratti e il runtime senza selezionare implementazioni opzionali. |
| `control-plane` | Avvio, composizione e arresto | Collega servizi e moduli. Nessuna libreria importa il binario. |

Il crate di protocollo già condiviso con il client resta distinto nella proposta. Il plugin deve verificare il grafo dei pacchetti e rilevare anche dipendenze in direzione vietata che non creano cicli.

### Caso guida per le code

Il binario `control-plane` collega il crate `scheduler` solo se la ricetta seleziona almeno una coda. Ogni modulo di coda fornisce e registra la propria strategia tramite i contratti condivisi. Con entrambe le code il server crea un solo motore e un solo worker.

Con `modules: []` verificare nel grafo di produzione l’assenza di `scheduler` e delle due code. Nel manifest dell’artefatto, `requestedModules` ed `effectiveModules` devono essere entrambi vuoti. Ripetere la verifica di assenza dello scheduler con il solo `runtime-config`. La compilazione di test che includono lo scheduler tramite `cfg(test)` non dimostra che sia presente nel binario.

| Ricetta | Strategie disponibili | Motore condiviso | `:enqueue` con richiesta valida |
| --- | --- | --- | --- |
| Senza code | Nessuna, invocazione diretta | Assente | 501 |
| Solo async | `per-function` | Uno | Disponibile |
| Solo sync | `shared-queue` | Uno | 501 di default, disponibile con abilitazione esplicita |
| Entrambe | Entrambe, predefinita `per-function` | Uno | Disponibile |

In Java, `SchedulerConfiguration.asyncInvocationEnabled` dà precedenza a `nanofaas.invocation.async-enabled`. Senza questa impostazione usa il profilo `FUNCTION_QUEUE`. `EngineInvocationEnqueuer` può quindi inoltrare anche un accodamento asincrono al gateway sync. Conservare nel percorso condiviso il controllo di capacità e le risposte HTTP comuni ai due profili.

Verificare il comportamento contro Java, compreso il rifiuto all’avvio di una strategia non disponibile. Provare ordine di esecuzione, rifiuto a coda piena, retry, rilascio della capacità e arresto. La CI deve fallire se una strategia viene rimossa dal modulo o ricollocata nel runtime o nello scheduler pur lasciando invariato il comportamento HTTP.

## Proprietà dei test

Spostare i test esistenti presso il codice di cui verificano il comportamento. Il criterio è la responsabilità osservata, anche quando il test richiede un server assemblato. La struttura proposta usa una directory `tests/` nello stesso crate del modulo e mantiene i test unitari privati accanto al codice quando necessario.

| Caso | Posizione proposta |
| --- | --- |
| Ordine per funzione, registrazione di `per-function`, accodamento HTTP, comando `enqueue` | `modules/async-queue/tests/` |
| Strategia `shared-queue`, rifiuto a coda piena e diagnostica CLI | `modules/sync-queue/tests/` |
| Worker, alternanza delle strategie e arresto del motore | `core/scheduler/tests/` |
| Avvio con entrambe le code, assenza di doppio worker e corrispondenza tra ricetta e binario | `control-plane/tests/` |

Prima della migrazione censire i test per proprietario e profilo, inclusi quelli in `crates/control-plane/tests/support/` e nella CLI. Per i test misti separare le asserzioni specifiche da quelle di composizione. Conservare i riferimenti ai casi Java. Confrontare i casi effettivamente eseguiti prima e dopo, identificando quelli esclusi da feature o filtri. Un test di modulo che avvia il server può ricevere il percorso del binario dal runner, senza introdurre dipendenze di produzione verso il control plane.

## Versione dei moduli

Nel checkout Java `d8baa2eb4`, `build.gradle` assegna `0.24.0` a tutti i progetti nel blocco `allprojects`. Nessuno dei 13 descrittori specifica una versione di rilascio del modulo. Il campo `schemaVersion=1` identifica il formato del descrittore. Il modulo build-metadata legge `project.version`.

**Moduli ufficiali.** A ogni rilascio del core tutti i moduli NanoFaaS passano alla stessa versione, anche se il loro codice è rimasto invariato. Si propone di ereditare la versione dal workspace e di far rifiutare al plugin un modulo ufficiale selezionato con versione diversa dal core.

**Moduli esterni.** Ogni modulo esterno selezionato deve dichiarare un intervallo di versioni del core compatibili, indipendentemente da dove si trova e dalla versione scelta dal manutentore. Prima di compilare il modulo, il plugin blocca la build se il vincolo manca, è malformato o esclude il core corrente. La diagnosi deve identificare il modulo, la versione del core e il vincolo rilevato o mancante.

Si propone un campo `requires.core` in `module.properties`. Il formato attuale non lo prevede. Adeguare il lettore e la validazione del descrittore Rust. Per il vincolo di esempio `>=0.24.0, <0.26.0`, provare il limite inferiore incluso, una versione interna e il limite superiore escluso. Il vincolo di compatibilità è distinto dalla versione del modulo richiesta nella ricetta.

| Esempio con core `0.24.0` | Versione del modulo | Esito proposto del controllo di versione |
| --- | --- | --- |
| Ufficiale | `0.24.0` | Accettato |
| Ufficiale | `0.23.0` | Rifiutato |
| Esterno compatibile con `0.24.x` | `2.3.1` | Accettato |
| Esterno che richiede almeno `0.25.0` | `2.3.1` | Rifiutato |

Per Rust si propone di leggere la versione effettiva da `package.version` nel manifesto Cargo risolto. API, server e CLI del modulo condividono la stessa versione. Il plugin confronta la versione con la versione richiesta dalla ricetta per gli esterni e con quella del core per gli ufficiali e registra per ciascun ID selezionato versione, origine e identità del contenuto nel manifest della build. Due checkout Git possono dichiarare la stessa versione e contenere codice diverso. Il commit resta quindi un dato distinto.

## Origini dei moduli Rust

Le ricette miste del plugin Gradle e quelle Rust di `xtask` usano oggi una lista di ID. Si propone di mantenere gli ID semplici per i moduli locali nella posizione convenzionale, senza cercare automaticamente alternative remote. Nella stessa lista, una voce con origine esplicita indica dove reperire un modulo. Aggiornare insieme lo schema Gradle, il lettore Rust, il convertitore e il passaggio dei dati dal plugin a `xtask`. Verificare le vecchie ricette e diagnosticare riferimenti duplicati o ambigui considerando anche la sorgente.

Esempio illustrativo di sintassi, con identificatori e versioni di esempio.

```yaml
controlPlane:
  modules:
    - async-queue
    - id: custom-autoscaler
      path: ../custom-autoscaler
      version: "2.3.1"
    - id: custom-forecasting
      git: https://example.org/forecasting.git
      rev: "<commit completo>"
      version: "1.4.0"
    - id: custom-offload
      registry: company
      package: nanofaas-custom-offload
      version: "1.2.0"
```

| Origine | Dati proposti | Prova di accettazione |
| --- | --- | --- |
| Locale | ID e percorso relativo al file che lo dichiara | Risolvere il modulo anche lanciando la build da una directory diversa. |
| Git | ID, URL, revisione e percorso nel repository se necessario | Identificare il commit e il pacchetto esatti. Rifiutare un ID incoerente. |
| Registry Cargo | ID, nome del registry, pacchetto e versione | Provare un registry pubblico e uno privato. Verificare che il pacchetto distribuito contenga descrittore, sezioni e test richiesti. |

**Proposta tecnica.** Il plugin delega a `xtask` la risoluzione e la composizione. Preparare per la ricetta un ambiente Cargo isolato con i moduli selezionati e le dipendenze necessarie, senza modificare il checkout. Conservare la provenienza e riutilizzare la stessa risoluzione per test, server e client. Tenere le credenziali fuori da ricette, log e manifest.

**Aggiornamenti espliciti.** Per un modulo esterno richiesto alla versione `2.3.1`, la pubblicazione di `2.3.2` non cambia la selezione. Se manca `2.3.1` o il modulo risolto dichiara una versione diversa, la build fallisce. Il plugin deve tradurre la versione del registry in un requisito di uguaglianza esatta.

**Proposta per la riproducibilità.** Per Git richiedere anche il commit completo. Per un percorso locale registrare l’impronta dei sorgenti, perché il contenuto può cambiare senza aggiornare la versione. Conservare la risoluzione delle dipendenze transitive e di test. Le build offline richiedono che tutte le sorgenti necessarie siano già disponibili localmente.

**Identità e provenienza.** La voce semplice `async-queue` indica il modulo interno. Una voce con lo stesso nome e un URL Git esterno identifica il modulo del repository indicato. Per le altre origini si propone di includere nell’identità il registry e il pacchetto, oppure il percorso locale risolto. La versione e la revisione precisano quale rilascio o contenuto usare.

| Nome in ricetta | Origine | Regola di versione |
| --- | --- | --- |
| `async-queue` | Interna, senza URL | Versione del core |
| `async-queue` | Git esterno `https://example.org/async-queue.git` | Versione esatta nella ricetta e intervallo di compatibilità dichiarato dal modulo |

**Prova di identità proposta.** Preparare due ricette, ciascuna con una delle voci sopra. Verificare che quella esterna funzioni anche in assenza della directory interna e che quella interna non acceda al repository esterno. Verificare l’origine effettiva nel manifest e nei messaggi di errore. Un nome coincidente non dimostra l’equivalenza dei contratti offerti.

**Verifica proposta.** Preparare una ricetta che combini le tre origini. Accertare che una sorgente esclusa non venga interrogata e che una sorgente selezionata non disponibile senza copia locale verificata produca un errore chiaro. Una build globale del workspace non è sufficiente come prova di isolamento.

## Vincoli di composizione

La ricetta seleziona le sorgenti. I vincoli stabiliscono se la selezione è valida. Il plugin deve conservare l’identità di ogni modulo durante la risoluzione, la compilazione, la registrazione delle estensioni, i test e la produzione del manifest. Una mappa indicizzata solo per nome perderebbe questa distinzione.

| Regola attuale | Verifica sulla selezione |
| --- | --- |
| `requires.strong` | Ogni dipendenza obbligatoria deve essere soddisfatta. |
| `requires.oneOf` | Deve essere soddisfatta almeno una delle alternative. |
| `requires.weak` | Attivare l’integrazione solo se la dipendenza compatibile è presente. |
| `conflicts` | Rifiutare le combinazioni dichiarate incompatibili. |

### Caso di accettazione con un fork di autoscaler

Il descrittore ufficiale di `autoscaler` richiede almeno una fra `async-queue` e `sync-queue`. Lo sviluppatore crea un ramo di `autoscaler`, modifica il vincolo per richiedere `redis-queue` e adegua l’integrazione se necessario. Nella ricetta seleziona il proprio autoscaler tramite URL Git, revisione e versione esatta, insieme a `redis-queue`. Il modulo ufficiale resta invariato.

| Moduli selezionati | Esito atteso del controllo delle dipendenze |
| --- | --- |
| Autoscaler ufficiale e sola `redis-queue` | Rifiuto per mancata soddisfazione di `requires.oneOf`. |
| Autoscaler modificato e `redis-queue` | Vincolo soddisfatto. Proseguire con le altre verifiche, la compilazione e i test di integrazione. |
| Autoscaler modificato senza la coda richiesta | Rifiuto con indicazione della dipendenza mancante. |

Verificare il secondo caso anche in assenza dei tre moduli ufficiali. Rimuovere le assunzioni della build che impongono gli ID delle code ufficiali a qualsiasi modulo chiamato `autoscaler`. Se la nuova coda usa il motore condiviso, la composizione deve poterlo includere senza richiedere una delle code ufficiali. La prova deve verificare che l’autoscaler riceva effettivamente i dati di carico della coda.

**Risoluzione proposta.** Conservare il significato dei riferimenti ufficiali esistenti. Permettere ai descrittori di distinguere in modo esplicito il modulo atteso quando due origini offrono lo stesso nome. Se il riferimento è ambiguo, indicare le origini candidate e chiedere una dichiarazione univoca. L’ordine nella ricetta non deve decidere la dipendenza.

**Prove proposte.** Provare due moduli omonimi con origini diverse e vincoli compatibili. Aggiungere un conflitto esplicito e verificare che la diagnosi riporti la regola e le due identità. Ripetere con moduli di nome diverso. Verificare anche la gestione delle risorse esclusive, ad esempio due registrazioni della stessa strategia.

## Verifica della ricetta tramite plugin

Il plugin Gradle usa già `xtask modules validate` per le ricette Rust. Oggi `xtask/src/modules.rs` incorpora con `include_str!` i descrittori di tutti i moduli. Questo vincolo impedisce una build con sorgenti parziali. La migrazione deve rimuovere tale requisito anche dalla composizione Cargo, dal server, dalla CLI e dal controllo OpenAPI.

La ricetta stabilisce il perimetro di risoluzione. Per esempio, con `modules: [async-queue]` si verifica il core, si include lo scheduler e si verifica async-queue. Nessun controllo richiede i file di sync-queue o un accesso alla sua sorgente. In CI si possono coprire tutti i 13 moduli con ricette distinte.

| Fase di ogni build | Controlli proposti |
| --- | --- |
| Risoluzione | Individuare i soli moduli selezionati. Un modulo richiesto irreperibile deve produrre un errore con ID e origine. |
| Struttura | Verificare directory, descrittori, dipendenze consentite, feature e presenza dei test dei moduli selezionati. |
| Vincoli | Applicare le regole di composizione alle identità risolte della ricetta. Segnalare le dipendenze obbligatorie mancanti senza abilitarle implicitamente. Ignorare le integrazioni facoltative assenti. |
| Compilazione e test | Eseguire i test del core, dei moduli inclusi e della loro composizione. Controllare isolamento, comportamento server, parità con Java, CLI e no-op. |
| Artefatto richiesto | Confrontare grafo di produzione, feature e moduli effettivi del server e della CLI con la ricetta. Escludere le dipendenze di test dagli artefatti. |

**Prove di accettazione proposte.** Compilare il solo core senza sorgenti dei moduli opzionali. Compilare con la sola coda async e con una sorgente remota esclusa irraggiungibile, verificando che non venga contattata. Selezionare poi un modulo mancante e controllare che il plugin segnali il problema. Un errore in un test di un modulo deve bloccare soltanto le ricette che lo includono.

### Test e ambiente di esecuzione

Il plugin esegue a ogni build i test unitari, architetturali e di integrazione del core e della selezione. Può avviare il server in locale e simulare le API dei provider. Per esempio, verifica le richieste Kubernetes e le risposte agli errori senza creare un Deployment. Le ricette con containerd richiedono un ambiente di verifica Linux con gli strumenti di compilazione necessari, incluso `protoc`. Una prova obbligatoria impossibile da eseguire deve risultare esplicitamente incompleta.

NanoLab gestisce separatamente le prove end-to-end su infrastruttura reale, compresa la creazione, l’invocazione e la rimozione delle risorse. Il plugin non richiede un cluster e non avvia NanoLab. Registrare separatamente gli esiti e identificare l’artefatto provato.

## Piano degli interventi approvato

Lavorare su un ramo locale per ciascun repository interessato, `nanofaas-rust` e `nanofaas-gradle-plugin`. Il repository Java rimane il riferimento in sola lettura. Non modificare gli SDK. Delegare le attività circoscritte, come il trasferimento di test e le verifiche CLI, ad agenti meno costosi. Riesaminare il codice e ripetere le prove prima di accettare ciascun intervento. Risolvere i fallimenti prima di procedere.

### 1. Fissare il confronto e provare l’isolamento

Partire da Rust `33a46c4` e dal plugin `fd36955`, registrando eventuali aggiornamenti. Per ciascuna riga della matrice sotto, collegare i file Java della revisione di riferimento del port ai file Rust, ai test esistenti, al proprietario di stato e risorse e alla ricetta minima. Distinguere le differenze già note dalle regressioni introdotte durante la migrazione. Conservare il riferimento Java delle prove CLI anche se il checkout locale è più recente.

Preparare una prova ripetibile dal plugin fino a Cargo con il solo core, poi con la sola `async-queue`. Usare copie temporanee senza le directory escluse e registrare gli accessi alle sorgenti. Riprodurre il problema dei descrittori incorporati e identificare gli altri accessi globali. Conservare i due casi come prove di regressione per i passi successivi.

### 2. Portare la selezione dalla ricetta al grafo Cargo

Aggiornare insieme lo schema della ricetta Gradle, `RecipeRust`, il convertitore, `xtask/src/recipe.rs` e `xtask/src/modules.rs`. Definire una versione del descrittore per le nuove informazioni e verificare la lettura delle ricette esistenti. Separare il caricamento dei descrittori selezionati dalla valutazione dei vincoli. Eliminare la dipendenza dal catalogo statico anche per costruire lo stesso `xtask`.

Provare su piccoli pacchetti locali, Git e registry la risoluzione riproducibile, le origini omonime, i limiti di versione, le dipendenze mancanti e i conflitti. Generare una composizione Cargo per ricetta che possa funzionare senza i manifest esclusi. Controllare anche dipendenze facoltative e di test. Il comando di validazione e la build devono usare la medesima selezione risolta.

### 3. Separare il core e migrare le due code

Estrarre i contratti, il runtime e i servizi comuni secondo la tabella del core. Ridurre `crates/control-plane/build.rs`, `src/lib.rs` e `src/bootstrap/state.rs` alla composizione necessaria. Verificare invocazione diretta, retry, callback, idempotenza e rilascio delle risorse con il solo core.

Estrarre motore e worker da `modules/execution_runtime`. Portare strategia per funzione, registrazione e gestione specifica di `:enqueue` in `async-queue`, lasciando al core la risposta prevista quando la funzione è assente. Migrare per primo questo modulo completo, inclusi test, CLI e OpenAPI. Ripetere per la strategia condivisa di `sync-queue`. Verificare i quattro profili della tabella delle code e il percorso dal plugin all’artefatto.

### 4. Rendere verificabile ogni crate

Adottare come struttura proposta `platform/modules/<id>/{api,src,cli,tests}`, con `Cargo.toml`, descrittore e frammenti OpenAPI pertinenti nella radice del modulo. Tenere i crate comuni in `platform/core/`. Collegare al plugin le verifiche di struttura, compilazione separata e test già descritte. Aggiornare le regole in `tools/architecture-dependencies.json`, i controlli in `scripts/check_architecture_dependencies.py` e `scripts/verify-cli-api.py` e la composizione OpenAPI perché usino la selezione risolta.

Provare deliberatamente una sezione assente, un server inattivo, una CLI no-op che modifica un comando, un import vietato e un test fallito. Ripetere escludendo il modulo difettoso. Verificare sia la diagnosi sul modulo selezionato sia il successo della ricetta che lo esclude. Controllare il binario di produzione separatamente dalla compilazione con `cfg(test)`.

### 5. Migrare gli altri undici moduli e provare le estensioni esterne

Procedere per gruppi. Per ogni modulo trasferire insieme contratti, implementazione, registrazione, CLI, descrittore, eventuale OpenAPI e test. Applicare i controlli del passo 4 a ogni gruppo. La colonna CLI descrive il comportamento atteso. Ogni riga richiede anche il confronto con Java e una prova che rilevi la perdita della logica server.

| Gruppo | Modulo | Responsabilità e prova caratteristica | CLI |
| --- | --- | --- | --- |
| Code, passo 3 | `async-queue` | Registrare la strategia per funzione e verificare ordine, saturazione e accodamento HTTP. | `enqueue` |
| Code, passo 3 | `sync-queue` | Gestire la coda condivisa e provare la saturazione con e senza `runtime-config`. | Diagnostica di `invoke` |
| Configurazione | `runtime-config` | Leggere e applicare una modifica valida, rifiutare quella invalida e preservare lo stato. | Attiva |
| Configurazione | `build-metadata` | Esporre i metadati e confrontarli con l’artefatto prodotto. | Attiva |
| Previsioni | `forecasting` | Verificare il risultato su dati noti e l’integrazione facoltativa con `runtime-config`. | Attiva |
| Previsioni | `forecasting-wasm` | Caricare ed eseguire un modello di prova, gestire un modello invalido e richiedere `forecasting`. | No-op |
| Controllo | `autoscaler` | Usare metriche delle code per decidere una variazione di repliche. Provare ciascuna coda ammessa e il rifiuto senza coda. | No-op |
| Controllo | `concurrency-control` | Applicare un limite di concorrenza. Verificare la dipendenza da `forecasting` e da almeno una coda ammessa. | No-op |
| Distribuzione | `p2p-discovery` | Aggiornare l’elenco dei peer e verificare la rimozione di quelli scaduti. | Attiva |
| Distribuzione | `offload` | Provare la decisione di inoltro con e senza le integrazioni facoltative di discovery e previsione. | Attiva |
| Provider | `k8s-deployment-provider` | Verificare le richieste di creazione, aggiornamento e rimozione verso un’API Kubernetes simulata. | No-op |
| Provider | `container-deployment-provider` | Provare il ciclo di vita del container locale e la gestione degli errori del motore simulato. | No-op |
| Provider | `containerd-deployment-provider` | Su Linux, verificare il ciclo di vita tramite il client containerd con servizio simulato. | No-op |

Provare separatamente i tre provider e rifiutare ogni coppia in conflitto. Le ricette con dipendenze deboli devono funzionare anche senza le sorgenti delle integrazioni assenti.

Per il caso Redis usare due moduli esterni di prova. Rendere espliciti la registrazione della strategia, il profilo di ammissione e il collegamento della sorgente di metriche. Sostituire le condizioni di compilazione legate alle due code ufficiali anche nell’avvio di `QueueRuntime`. Verificare le condizioni di avvio dell’autoscaler oggi legate a Docker o Kubernetes. Distinguere il calcolo della decisione dall’applicazione delle repliche, che richiede un destinatario.

Eseguire la ricetta del fork e della coda senza i tre moduli ufficiali. Provare con un destinatario simulato che il carico raggiunga il fork e provochi la decisione attesa, senza ripiego silenzioso sull’invocazione diretta. Questa prova riguarda l’estensibilità e non richiede di distribuire un nuovo provider Redis.

### 6. Verificare la copertura e preparare le PR

Mantenere una matrice CI di ricette esplicite che nel complesso esercitino i 13 moduli ufficiali. La matrice appartiene alla CI del progetto e non alimenta il risolutore del plugin. Includere il solo core, le quattro combinazioni delle code, i tre provider separati, le integrazioni deboli presenti e assenti e le prove di moduli esterni. Verificare la compatibilità delle ricette Java esistenti nel plugin.

Per ciascuna ricetta conservare identità e versioni richieste ed effettive, grafo di produzione, feature, test eseguiti ed esclusioni motivate, contratto HTTP/OpenAPI e superficie CLI. Confrontare con il censimento iniziale. Ripetere da checkout parziale e verificare che nessun file del checkout venga riscritto dalla composizione. Rimuovere i vecchi percorsi di registrazione e i controlli globali sostituiti.

Aggiornare documentazione, esempi di ricetta e istruzioni per pubblicare un modulo completo di test. Provare localmente Rust con il plugin del ramo corrispondente. Solo alla fine effettuare push e aprire PR coordinate, indicando revisioni, prove eseguite e verifiche ancora da svolgere in CI. Tenere separati i risultati NanoLab. La parità dei 13 moduli richiede evidenze per tutte le righe della matrice e la verifica dei confini architetturali.

## Riscontro dell’implementazione sui rami di lavoro

La [guida ai pacchetti](../architecture/selected-modules.md) descrive i percorsi
effettivi e la [baseline](../testing/module-migration-baseline.md) registra quelli
iniziali. I rami coordinati sono `refactor/selected-module-crates` in Rust e
`feature/selected-rust-modules` nel plugin Gradle.

- I 13 moduli possiedono un crate, un’API, una sezione server e una CLI. Le
  39 suite obbligatorie sono distribuite nei moduli. La CLI ha sette estensioni
  attive e sei senza comandi. I test HTTP e di processo possono ancora usare
  un punto di ingresso nell’host e fixture condivise.
- L’estrazione del core è parziale rispetto alla ripartizione proposta.
  Lo scheduler possiede motore, worker e lavoro in attesa. Il runtime possiede
  idempotenza, retry, limiti di frequenza, timer e utilità condivise.
  `core-services` contiene la decodifica dei testi HTTP. Catalogo, configurazione,
  invocazione e capacità sono ancora nel control plane. Vari adattatori con tipi
  privati degli host sono compilati tramite `#[path]`.
- La verifica locale ha coperto la build Gradle del core e di async-queue,
  checkout parziali, controlli negativi, la composizione con entrambe le code,
  i provider separati, P2P con offload e la ricetta esterna con destinatario
  simulato. Il confronto della CLI con il riferimento Java ha coperto 36 operazioni.
  Il registry di prova è locale. Non sono state usate credenziali di un registry
  privato né eseguiti scenari NanoLab.
- Il controllo globale ha esaminato 2.117 profili di dipendenze. Le 11 regole
  sulle sorgenti non hanno prodotto violazioni o errori fatali. Le segnalazioni
  irrisolte sono escluse da questa conclusione. I controlli globali rimangono
  separati dalla verifica della singola ricetta.
- La matrice CI è la verifica ripetibile per ricetta. Conservare i log insieme
  ai manifesti e distinguere gli scenari ignorati per infrastruttura. La parità
  funzionale completa e l’estrazione integrale del core restano da certificare.
