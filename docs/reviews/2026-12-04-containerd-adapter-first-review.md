# Prima revisione dell’adattatore containerd

DeepSeek ha consegnato un prototipo isolato sul client gRPC Rust upstream.
Dopo le correzioni di compilazione, la prova con socket Unix simulato ha
riprodotto questo comportamento su `AlreadyExists`.

| Versione | RPC osservate |
| --- | --- |
| Prima della correzione | `images.get`, `containers.create`, `tasks.delete`, `snapshots.remove`, `containers.delete` |
| Dopo la correzione | `images.get`, `containers.create` |

La fixture corretta verifica anche che CNI non riceva una richiesta
`DEL`. Passano sette prove nel worktree di revisione. Il rifiuto di
`Create` non conferisce proprietà. In caso di timeout o risposta persa,
la riconciliazione deve verificare l’identità prima di qualsiasi rimozione.
La baseline Java usa un riscontro positivo da `containers.create` prima
di compensare una creazione. Il difetto qui riprodotto riguarda il
prototipo Rust.

## Condizioni per l’integrazione

- **Creazione.** La prova serve oggi un’immagine già presente e risponde con
  mount fittizi. Il provider deve effettuare il pull, preservare ENTRYPOINT
  e CMD dell’immagine e preparare lo snapshot prima di chiederne i mount.
  La specifica OCI va desunta dall’immagine e dalle proprietà ammesse da
  NanoFaaS. I test su una stringa JSON non dimostrano l’avvio con crun.
- **Rete e cleanup.** La fixture fornisce indirizzi statici. Occorre un owner
  concreto per il namespace di rete, l’attachment CNI e il suo recupero.
  La pulizia deve seguire le precondizioni reali del runtime e mantenere
  l’identità degli oggetti rimasti dopo un errore, anche a processo riavviato.
- **Recovery.** Il prototipo verifica namespace e prefisso in un helper,
  ma la verifica non è ancora collegata a tutte le mutazioni. La release
  richiede un’identità persistente verificata prima di inventario o cleanup,
  inclusi ID, etichette e replica. [Bug Java #317](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/317)

Le configurazioni supportate e gli scenari già usati sono nel
[piano containerd](../superpowers/plans/2026-12-04-local-container-providers.md#rootless-containerd-acceptance).
Sul sistema di test non è stato trovato un socket containerd utilizzabile.
Resta versionata la [prova di trasporto in sola lettura](../../tools/containerd-transport-probe/README.md).
Il codice sperimentale resta isolato finché non soddisfa i contratti sopra.

## Aggiornamento del 5 dicembre

Lo snapshot usa ora `Prepare` e restituisce i mount della risposta. Il
padre proviene dal riferimento `overlayfs` sulla configurazione OCI già
scompattata. L’operazione prende la lease dal chiamante e usa un token
distinto per verificare la rimozione. Il futuro lifecycle resta responsabile
della durata della lease e della sua persistenza in caso di errore.
[Prove riproducibili su socket locale](../../tools/containerd-transport-probe/README.md)

Per il pull, la prova usa `Transfer` con la stessa richiesta documentata dal
bytecode di `ImagesServiceImpl` e `TypeUrls` in `containerd-java` 0.25.0.
`OCIRegistry` e `ImageStore` usano lo stesso riferimento. Il daemon conserva
i metadati e scompatta `overlayfs` per la piattaforma richiesta. La fixture
verifica i messaggi `Any` sul socket, compresi i nomi privi di prefisso usati
dalla libreria Java. Restano da verificare la selezione della configurazione
OCI dell’immagine e il percorso con CNI e `crun`.

La consegna DeepSeek via Claude Code sullo Spark con `--effort xhigh`
usava `TransferRequest.src` e `.dst`, campi assenti dal client fissato, e
modellava il resolver come una mappa. La revisione ha scartato quella patch.
L’implementazione accettata usa `source` e `destination` di tipo `Any`,
`RegistryResolver.host_dir` e `ImageStore.unpacks`, verificati contro il
client generato e la dipendenza Java 0.25.0.

Il [test con daemon](../../tools/containerd-transport-probe/README.md#prova-locale-con-un-daemon)
passa su Linux x86_64 con containerd 2.2.2. Ha verificato il download da
un registry locale, lo scompattamento, il chain ID, i mount e la presenza
dello snapshot nella lease restituita dal daemon. La rimozione con token
diverso è rifiutata. La rimozione con il token corretto può essere ripetuta.
Il fixture gestisce la lease e fornisce il digest della configurazione.
La release richiede ancora che il lifecycle assuma queste responsabilità.

## Lettura della configurazione OCI

La lettura limitata `Content/Read` è stata implementata da DeepSeek via
Claude Code con `--effort xhigh`. La revisione ha riusato la validazione del
digest già presente per gli snapshot e verificato namespace, timeout unico,
offset e lunghezza sul socket Unix. Il resolver usa i descrittori come
autorità per il tipo di media. Il test locale con containerd 2.2.2 verifica
un manifest diretto e un indice multiarch per lo stesso image config,
inclusi `Entrypoint`, `Cmd`, `Env`, `User` e `WorkingDir`.

Il resolver Java di `containerd-java` 0.25.0 rifiuta i manifest senza
`mediaType` nel corpo, anche con descrittore valido. Rust accetta l’omissione
prevista dal formato OCI. La verifica Java usa stub gRPC locali. Il test
Rust usa il daemon e il registry sintetico.
[Issue Java #336](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/336) ·
[Oracolo Java riproducibile](../../tools/java-oracles/containerd-oci-media-type/README.md)

## Esecuzione reale del task

La fixture usa la configurazione letta dal registry per avviare BusyBox
con containerd e shim 2.2.2 e crun 1.8.1. Dopo l’avvio attende il codice
42, che richiede ambiente e directory di lavoro corretti. Rimuove task,
metadati e snapshot, nell’ordine. I cgroup sono disabilitati nel wrapper
del test. L’identità, la lease e il momento in cui rilasciarla restano
responsabilità del lifecycle del provider.
[Prova riproducibile con crun](../../tools/containerd-transport-probe/README.md#prova-locale-del-task-con-crun)

La revisione della consegna DeepSeek per `Tasks` ha sostituito il wrapper
protobuf del root filesystem con `CreateTaskRequest.rootfs`, il campo
ripetuto di mount del client fissato. Il modulo applica il namespace e la
scadenza di ogni RPC, rifiuta PID nulli e verifica l’ID restituito da
`Create`. Su errore riporta il codice gRPC e lascia al chiamante la
decisione sul recupero. Le fixture gRPC coprono anche `Unavailable` e
`NotFound` separatamente. La verifica con la catena CNI reale dimostra
l’accesso HTTP dal task al gateway e il rilascio del lease IPAM. I plugin
sono avviati dalla fixture. Il core senza feature esclude il client
containerd sia dalle dipendenze di compilazione sia da quelle runtime.

## Metadati con identità verificata

Il modulo `ContainerRecord` consegnato da DeepSeek e revisionato usa
namespace, ID, chiave snapshot e token della replica per verificare la
risposta di `Create` e il `Get` che precede `Delete`. La risposta inconcludente
e un token diverso bloccano la rimozione. Il daemon locale conserva il
container dopo un secondo `Create` rifiutato con `AlreadyExists` e una
rimozione con token diverso. Il proprietario avvia il task e rimuove i
metadati dopo la terminazione. Containerd non offre un confronto atomico
in `Delete`. Il lifecycle applicativo deve serializzare il recupero e le
mutazioni per la stessa identità. Il test copre il contratto sul daemon.
La persistenza nel catalogo rimane da collegare.

## Identità dell’utente OCI

Il builder Java della dipendenza 0.25.0 trasforma un utente nominato in UID
e GID 0 dentro il container. Il resolver Rust usa gli account dell’immagine,
conserva il gruppo primario e applica i gruppi supplementari quando manca
un gruppo esplicito. Un nome sconosciuto fa fallire la risoluzione. Il test
con mount sintetico, containerd 2.2.2 e crun 1.8.1 ha verificato dall’interno
del processo UID 1000, GID 1001 e gruppo supplementare 1002. Il lettore
confinato nel mount usa `openat2` e accetta solo file regolari entro la
dimensione prevista dal chiamante. Il lifecycle del provider dovrà
preparare e smontare lo snapshot prima di inviare la specifica OCI.
[Issue Java #337](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/337) ·
[Oracolo Java](../../tools/java-oracles/containerd-oci-user/README.md)

## Catena CNI in Rust

Il control plane ha ora un esecutore CNI privato usato dai test. La consegna
DeepSeek è stata rivista per condividere l’invocazione dei plugin tra `ADD`
e `DEL`, validare il nome eseguibile e verificare che `ADD` restituisca un
oggetto JSON. L’esecutore riusa il runner con stdin, ambiente del figlio,
letture limitate e scadenza. Conserva l’ultimo risultato valido dopo un
`ADD` parziale e prova tutti i plugin in ordine inverso per `DEL`. Il chiamante
decide le compensazioni e conserva identità e risultato per i retry.

La prova reale avvia `bridge`, `firewall` e `loopback` e verifica il rilascio
del lease `host-local`. Il test con il task e gateway resta una prova
separata. La produzione richiede ancora l’innesto di questo esecutore
nel lifecycle e il recupero del collegamento di rete dopo riavvio.
[Comandi locali riproducibili](../../tools/containerd-transport-probe/README.md#prova-locale-della-catena-cni-in-rust)

## Arresto del task

Il client invia TERM e attende l’uscita. Solo la scadenza dell’attesa
autorizza KILL. Una cancellazione del trasporto o un errore ambiguo
lasciano al lifecycle la responsabilità del recupero. Nel fixture una
scadenza di rete identica a quella locale poteva arrivare come `Cancelled`
o `Unknown`. L’attesa locale ora scade prima del limite gRPC e guida
l’escalation. Il test locale con CNI e crun verifica uscita gestita e
escalation, con segnali all’init nel wrapper senza cgroup. Il test sul
socket verifica separatamente `all=true` per la richiesta Rust.

## Specifica OCI usata dal task reale

Il compositore consegnato da DeepSeek applica gli argomenti dell’immagine,
gli override e le credenziali numeriche già risolte. Mantiene la precedenza
ambiente di base, immagine e configurazione del chiamante. La revisione
impedisce che un percorso di rete CNI vuoto o relativo faccia ricadere il
task nella rete del processo chiamante. La fixture usa la stessa specifica
Rust sia con CNI sia con UID e GID subordinati. Le prove non attestano
ancora risorse cgroup, mount DNS o completamento del provider.

La prova del task usa ora l’indirizzo restituito da CNI. La selezione
ignora le interfacce esplicitamente associate all’host, a un altro
namespace o a un’altra interfaccia del task. Il test raggiunge l’endpoint
HTTP sintetico e verifica anche la direzione dal task al gateway.

## Creazione e rilascio della lease

La consegna DeepSeek crea la lease con namespace, ID e token del chiamante.
Prima di rilasciarla, verifica di nuovo l’ID e il token tramite `Leases/List`.
La prova con containerd 2.2.2 conferma che il token estraneo viene rifiutato,
che la lease del proprietario viene rimossa e che i metadati continuano a
proteggere lo snapshot necessario all’avvio. Il catalogo resta il proprietario
designato della persistenza e dei retry. Containerd non offre un confronto
atomico nel rilascio, quindi il lifecycle deve serializzare le mutazioni
della stessa identità.

## Composizione del task e identità della rete

Il lancio privato del control plane usa lo stesso snapshot per leggere
l’account dell’immagine e creare il task. Il test locale con UID e GID
subordinati verifica UID 1000, GID 1001 e gruppo supplementare 1002. Un
account mancante restituisce un errore, smonta il rootfs e lascia assenti
i metadati del container e il task.

Le impostazioni OCI per comando, ambiente, namespace, `cgroupsPath` e
`cpuset` passano dallo stesso compositore. Con cgroup v2 delegati, containerd
2.2.2 e crun 1.8.1 il test usa il percorso generato da Rust e verifica nel
kernel quota e peso CPU, riserva e limite di memoria. La maschera CPU e il
flag protobuf `systemd_cgroup` sono verificati in serializzazione. La prova
delegata usa cgroupfs.
[Fixture dei cgroup](../../tools/containerd-transport-probe/tests/native-delegated.sh)

Il runner carica la rete per nome dichiarato, con precedenza alle
`.conflist` ordinate e fallback a `.conf` e `.json`. Può ricostruire gli
input dei plugin dal conflist effettivo anche dopo la rimozione del file
operativo. La chiave del catalogo identifica il tentativo. Il record privato
CNI conserva la configurazione originale e l’eventuale risultato di ADD.
L’accettazione richiede ancora l’uso di entrambi nella registrazione e nel
recupero dopo un arresto prima della pubblicazione.
[Confini del catalogo e piano di accettazione](../superpowers/plans/2026-12-04-local-container-providers.md#rootless-containerd-acceptance)

La composizione privata prepara l’immagine nella cache di containerd e
restituisce l’identità che il coordinatore dovrà salvare. Nella stessa
fixture nativa la preparazione lascia assenti metadati del container,
task e nuove ricevute CNI. La prova serializza il record, avvia il task
e riceve il codice di uscita 42 dopo l’accesso HTTP dal task. Un tentativo
di pulizia con la cache CNI spostata lascia intatto l’indirizzo assegnato.
Con la cache originale, lo stesso record permette di rimuovere task,
metadati e allocazione IP anche dopo aver rimosso la configurazione di
rete operativa. Una seconda pulizia termina con successo.

La fixture esercita anche il primo salvataggio tramite il coordinatore.
Prima del rename, un errore lascia vuoti il catalogo e il registro.
Dopo il rename, un errore di conferma lascia il record pendente sul disco,
blocca le mutazioni e mantiene il dispatch chiuso. Nei due casi la prova
non osserva nuovi namespace o ricevute CNI. Con un salvataggio riuscito
il registro riserva il nome e un successivo salvataggio per un’altra
funzione conserva esattamente il record pendente.

La normale mutazione di registrazione del coordinatore comprende ora il
salvataggio iniziale, l’avvio, la readiness HTTP e il salvataggio finale.
La prova nativa con cgroup delegati annulla il chiamante durante il primo
salvataggio e conferma che il coordinatore completa la pubblicazione.
Quando il task è già sano e il salvataggio finale è sospeso, il registro
mantiene la funzione indisponibile.

La stessa prova inietta due errori al salvataggio finale. Prima del rename,
il coordinatore rimuove il task, libera l’allocazione CNI e poi rimuove il
record pendente. Se il rename è riuscito e la conferma è incerta, conserva
il task, lascia la funzione indisponibile e blocca le mutazioni. Il record
sul disco ha la stessa identità del tentativo pendente.

Questa integrazione è compilata per i test della feature containerd. Il
recupero del catalogo durante l’avvio del control plane resta da collegare.

## Osservazione di una replica esistente

La prova con cgroup delegati osserva senza mutazioni una replica in
esecuzione. Verifica PID e indirizzo dopo aver rimosso la configurazione
CNI operativa. Il token estraneo e il percorso di un namespace privo di
mount producono errori distinti. Dopo la pulizia, la stessa osservazione
conferma l’assenza del task. Il coordinatore di startup potrà usare questo
riscontro prima di verificare la readiness della replica.

Con `NANOFAAS_NATIVE_CONTROL_PLANE=1 NANOFAAS_NATIVE_RESTART=1`, la fixture
delegata riavvia containerd dopo la pubblicazione. Una nuova connessione
rilegge l’identità dal catalogo, verifica il task e la ricevuta CNI e
controlla `/health`. La prova conferma lo stesso PID e lo stesso endpoint,
poi completa la pulizia usando il record salvato. Un record assente,
corrotto o ancora pendente restituisce un esito distinto.

## SDK Rust originale nel task containerd

La fixture delegata ha avviato il binario `one-shot-workload` compilato con
l’SDK Rust dal commit Java `8a681ff4a83badd28f8350f68f227737e8cb5ce8`.
Dopo il riavvio di containerd il task conserva PID e incarnazione.
Attraverso il bridge CNI, il test legge `/health` e
`/runtime/status`, invia due `POST /invoke` e verifica output 23 e 24.
Entrambe le ricevute riportano `RELEASED` con l’identificatore di
esecuzione e il tentativo attesi. La prova copre il trasporto nativo e
il contratto runtime dell’SDK.

Per riprodurla, usare il [binario originale compilato per la prova Docker](../testing/m4-docker-release-preview.md#one-shot-con-sdk-rust-su-docker-engine-reale).
Il registry temporaneo offre `registry.invalid/nanofaas/probe:sdk` quando
`NANOFAAS_NATIVE_ONE_SHOT_ROOTFS` indica la directory seguente. Oltre
all’SDK servono i parametri della fixture delegata per crun, BusyBox e CNI.

```sh
rootfs=$(mktemp -d)
install -D -m 755 "$workload" "$rootfs/bin/fixture"
ldd "$workload" |
  awk '$2 == "=>" && $3 ~ /^\// {print $3}; $1 ~ /^\// {print $1}' |
  while IFS= read -r library; do
    install -D -m 755 "$library" "$rootfs$library"
  done
NANOFAAS_NATIVE_ONE_SHOT_ROOTFS="$rootfs" \
  sh tools/containerd-transport-probe/tests/native-delegated.sh "$containerd"
```

### Dispatch ordinario dalle API

Con `NANOFAAS_NATIVE_CONTROL_PLANE=1` e la stessa rootfs, la fixture
delegata chiama le API sul router del control plane. Il POST di
registrazione restituisce 201 con modalità `DEPLOYMENT` e backend
`containerd`. L’invocazione usa l’endpoint pubblicato dal coordinatore
e restituisce 200 con output 23. Il runtime originale restituisce una
ricevuta `RELEASED` associata allo stesso identificatore di esecuzione.

Il dispatch ordinario richiede la selezione di containerd, una
registrazione pubblicata per quel backend e una generazione attiva.
Resta da collegare l’ammissione one-shot del provider.

### Cancellazione ordinaria dalle API

Il coordinatore salva la fase `Pending` con l’identità originale prima
di chiudere l’ammissione e intervenire sul runtime. La stessa fase
riserva l’identità per completare la pulizia dopo una registrazione
interrotta o una cancellazione. Il drain ordinario usa il timeout della
funzione, come il provider Java.

La fixture nativa con containerd, CNI e SDK Rust originale esercita
`DELETE /v1/functions/{name}`. Un errore di salvataggio prima del rename
restituisce 503 e conserva il record pubblicato e il task in esecuzione.
Con la ricevuta CNI temporaneamente indisponibile, DELETE restituisce
409 `FUNCTION_REMOVAL_PENDING`, l’invocazione restituisce 409 e il
catalogo conserva la stessa identità. Ripristinata la ricevuta, un
nuovo DELETE restituisce 204 e rimuove task, ricevuta e record.

### Ripristino del control plane

L’avvio controlla le identità containerd nell’intero catalogo prima di
accedere al runtime. Se due record validi rivendicano lo stesso token o
handle, il control plane rifiuta l’avvio. Anche una DELETE successiva
richiede quindi un catalogo senza quel conflitto. I record legacy, quelli
malformati e quelli di una posizione diversa restano indisponibili e
conservati.

La fixture ricrea `AppState` dal catalogo con lo stesso daemon. Un task
pubblicato e pronto conserva PID e identità, e il router ottiene 200 e
output 37 dall’SDK Rust originale. La fixture presenta anche due record
per lo stesso task pendente effettivamente in esecuzione. Verifica che il
conflitto lasci intatti task e catalogo. Rimosso il duplicato, il nuovo
avvio pulisce l’intento pendente e salva il catalogo senza quella funzione.

### Sostituzione all’avvio

Per una singola replica ferma o assente, l’avvio pulisce l’identità
precedente e salva un nuovo tentativo in fase `replacing` prima del
lancio. Questa fase conserva il nome e la capacità desiderata. Un
riavvio promuove una sostituzione già pronta conservandone l’identità.
Se il task manca, completa la pulizia usando l’identità salvata prima
di riservarne un’altra. Con proprietà o stato non verificabili, il
record resta indisponibile e il runtime resta intatto. Il salvataggio
precede l’installazione della capacità e dei riferimenti HTTP.

La fixture delegata con containerd e CNI reali e l’SDK Rust originale
ferma una replica e verifica token e ID nuovi. Presenta poi un tentativo
`replacing` in esecuzione. Senza la ricevuta CNI, il record resta
indisponibile e intatto. Ripristinata la ricevuta, l’avvio pubblica lo
stesso tentativo mantenendone il PID. Infine la fixture elimina il solo
task e lascia la ricevuta CNI. L’avvio rimuove la vecchia ricevuta, usa
un nuovo token e ripristina le invocazioni. Le invocazioni dopo ogni
recupero riuscito restituiscono 200 e output 41.

La fixture dei guasti usa lo stesso salvataggio atomico del prodotto e
inietta un errore prima o dopo il rename, sia alla riserva sia alla
pubblicazione. In tutti e quattro i casi l’avvio restituisce un errore.
Un errore alla riserva lascia rispettivamente la vecchia identità
pubblicata o la nuova identità in fase `replacing`. In entrambi i casi
la prova osserva l’assenza del task e di una nuova ricevuta CNI.
Un errore alla pubblicazione lascia il task pronto con la nuova
identità. L’avvio successivo legge la fase effettivamente scritta e
mantiene la replica e il PID già presenti. Dopo il recupero, DELETE
rimuove la replica e restituisce 204 in tutti i casi.

### Formato di catalogo per repliche indicizzate

Il formato privato v2 usa la stessa chiave del catalogo, un intento
della funzione e gli identificativi dei tentativi per indice da 1.
Il numero desiderato resta nei metadati del catalogo. L’intento di
pulizia rende esplicito che l’avvio non può riadottare le risorse.
Una mappa vuota con intento di mantenere la funzione non la cancella.

Il lettore importa i record v1 come replica di indice 1. La fixture
nativa riapre un catalogo v1 e verifica la stessa identità, lo stesso
PID e una nuova invocazione tramite l’SDK Rust originale. Le fixture
del codec provano mappe vuote e sparse, indici duplicati o non validi e
identità duplicate. Prima di interagire con containerd il recupero
confronta anche le identità decodificabili dei record che poi rifiuta.
La fixture con un task in esecuzione verifica che un conflitto fra
record o all’interno di un singolo record lasci task e catalogo intatti.

### Dispatch ordinario su più repliche

L’avvio dell’anteprima verifica i task pubblicati, le ricevute CNI e
la readiness negli indici attesi. Il catalogo mantiene la proprietà
durevole. Il pool derivato usa l’identità immutabile del tentativo per
risolvere l’endpoint e il dispatcher verifica la generazione e la lease
prima dell’invio. Anche una registrazione a replica singola passa dallo
stesso pool. Una funzione desiderata con zero repliche resta registrata
e le sue invocazioni ricevono `RUNTIME_HANDLER_SATURATED` con
`statusCode` 503.

La fixture usa due task reali con l’SDK Rust originale. Prima e dopo
aver ricreato `AppState`, due invocazioni raggiungono entrambe le
repliche. Per ciascuna invocazione la ricevuta `RELEASED` compare su un
solo endpoint. Gli ID e i PID dei task restano identici dopo il riavvio.
La stessa fixture verifica il caso a zero e la rimozione dell’endpoint
precedente dal catalogo. Il recupero di indici mancanti e lo scaling
su più repliche restano da collegare. Il controllo sorgente ammette
l’import privato della
facciata da `invocation` e la fixture vieta gli import diretti del
codec e del runtime.

### Cancellazione di più repliche

DELETE persiste l’intento di pulizia prima di ritirare la generazione
della funzione. L’ammissione del pool si chiude e le lease HTTP già
spedite condividono la scadenza determinata dal timeout della funzione.
La pulizia verifica le posizioni di tutti i tentativi e prova a rimuoverli
in ordine decrescente di indice. Un errore lascia durature tutte le
identità. L’API segnala solo quelle che richiedono ancora pulizia.

Con due task reali, il guasto prima del rename restituisce 503 e lascia
entrambi in esecuzione. La fixture rimuove temporaneamente la ricevuta
CNI dell’indice 2 e verifica 409 `FUNCTION_REMOVAL_PENDING`, la rimozione
completa dell’indice 1 e il rifiuto delle nuove invocazioni. Dopo il
riavvio, l’intento resta identico e l’API indica ancora l’identità
dell’indice 2 come pendente. Ripristinata la ricevuta, DELETE restituisce 204 e rimuove il
record. La fixture conserva un record estraneo malformato. Verifica
anche DELETE di una funzione registrata con zero repliche.

Un guasto dopo il rename restituisce 503 con esito incerto e lascia
entrambi i task in esecuzione. Ricreando lo stato del control plane,
l’avvio rilegge l’intento duraturo e rimuove entrambi i task, le
ricevute CNI e il record della funzione, conservando il record estraneo.

### Registrazione ordinaria con più repliche

POST a zero repliche salva direttamente il deployment desiderato con
una mappa vuota. La fixture usa un tag inesistente nel registry locale
e ottiene 201. Per un conteggio positivo il coordinatore prepara
l’immagine una volta, limita gli identificativi in base al budget del
catalogo e salva l’intento di pulizia con tutte le identità prima di
creare risorse per i task. Il salvataggio finale precede la pubblicazione
nel pool e l’apertura della generazione.

Il POST con due repliche conserva due token distinti nel catalogo.
Quattro invocazioni raggiungono entrambi gli endpoint e le ricevute
mostrano un solo task per esecuzione. Nel caso di rollback, la prova
sospende il salvataggio finale mentre entrambi i task sono pronti e il
dispatch è ancora chiuso. L’errore prima del rename lascia al
coordinatore l’intento già salvato. La stessa pulizia della DELETE
rimuove entrambi i task e il record, conservando la disponibilità delle
mutazioni successive.

Il record CNI consegnato da DeepSeek è stato ridotto e riusa il
serializzatore limitato del catalogo. Dopo la creazione, l’aggiornamento può
salvare solo il risultato di ADD. Lettura, aggiornamento e cancellazione
verificano token, namespace e ID della replica. Le prove distinguono un
errore prima del commit da un esito incerto dopo il rename.

La fixture CNI riapre il record a file operativo rimosso e usa il conflist
originale per DEL. Ripete la pulizia dopo un ADD con risultato perso e
verifica, in entrambi i casi, il rilascio dell’indirizzo IP. Questo prova
il recupero dell’attachment con i plugin reali nella stessa namespace
di mount. Il riavvio del binario completo resta da provare quando il
provider sarà selezionabile fuori dalla composizione di test.

Con le dipendenze Java fissate, cambiare la directory IPAM nel conflist
prima di DEL lascia l’indirizzo originale allocato anche quando detach
restituisce successo. La prova usa il plugin host-local reale e conferma
che ripristinando il conflist originale si libera l’indirizzo. La cache
Java preserva il risultato, il nome della rete, l’ID e l’interfaccia.
[Riproduzione Java](../../tools/java-oracles/containerd-cni-config-drift/README.md) · [Issue Java #341](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/341)

## Arresto con controllo di proprietà

Il passaggio proposto da DeepSeek è stato rivisto per usare l’enum di stato
del client containerd. Verifica namespace, ID, snapshot e token nei
metadati prima di mutare il task. Conferma l’assenza del task prima di
consentire al chiamante di liberare la rete. Conserva metadati, snapshot
e lease per la fase successiva. Una risposta ambigua o uno stato
`Paused` o `Pausing` lascia la rimozione pendente.

Con il daemon locale, il test del control plane rifiuta il token estraneo,
rimuove un task già fermo e arresta un task in esecuzione con cgroup v2
delegati. Verifica anche la seconda richiesta di pulizia a metadati rimossi.
Una prova separata sullo stesso daemon conferma che il client può eliminare
un task nello stato `Created` e poi ricrearlo dallo stesso snapshot.

## Ciclo di vita della rete per un tentativo

Il collegamento rivisto applica l’ordine record, namespace e ADD. Salva
il risultato prima di restituire l’indirizzo al chiamante. Il recupero
verifica l’identità e usa la configurazione originale per DEL, poi
smonta il namespace ed elimina il record. Con il namespace già assente
o con il solo file riservato passa ai plugin un namespace vuoto. Un
percorso esistente senza il record corrispondente resta intatto.

La prova nativa chiama direttamente il nuovo lifecycle. Copre il
riutilizzo della ricetta CNI dopo la rimozione del conflist, il record
assente con namespace presente, il rifiuto di un namespace containerd
diverso e la pulizia dopo la perdita del risultato ADD e del mount.
Il collegamento tra questo lifecycle, la registrazione e il ripristino
del catalogo è ancora in lavorazione.

La prova con due namespace di rete Linux mostra che Java passa lo stesso
`CNI_CONTAINERID` a host-local quando due namespace containerd riusano
l’ID della replica e la rete. Il secondo ADD fallisce e un DEL per il
secondo task libera l’allocazione del primo. Rust usa come identità CNI
il token del singolo tentativo, mantenendo namespace e ID containerd nel
record di proprietà. La prova nativa collega due tentativi con lo stesso
ID e verifica che la pulizia del primo lasci intatto l’IP del secondo.
[Riproduzione Java](../../tools/java-oracles/containerd-cni-identity/README.md) · [Issue Java #342](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/342)


## Avvio del task con la rete Rust

La fixture fornisce la configurazione sintetica e una directory privata.
Il test del control plane crea l’attachment, avvia il task nel namespace
restituito e verifica la richiesta del task al gateway del registry.
Dopo l’arresto libera la rete con il conflist salvato, poi rimuove
metadati, snapshot e lease. Un secondo tentativo reale conserva la
propria allocazione mentre il primo viene rimosso. I test rifiutano anche
un rilascio con namespace containerd o ID della replica diversi.

## Avvio e compensazione di un tentativo

I due ingressi del candidato lavorano sull’identità del tentativo
conservata dal chiamante. L’avvio verifica l’identità prima di collegare
la rete, passa all’OCI il namespace restituito da CNI e comunica IP e PID.
La compensazione arresta il task di proprietà verificata, libera la rete
dalla ricetta salvata, smonta il percorso temporaneo del rootfs e rimuove
metadati, snapshot e lease. Un errore interrompe la sequenza e il prossimo
retry usa lo stesso tentativo.

La fixture locale con containerd e crun copre il rilascio dopo un task
fermo, dopo un task attivo con cgroup delegati e dopo un errore nella
risoluzione dell’utente. Nell’ultimo caso lascia appositamente un mount
nel percorso riservato e verifica che la compensazione lo rimuova.
La suite del profilo containerd ha superato 1.199 test e le nove regole
della scansione sorgente sono passate. Il coordinatore deve ancora
salvare e ripristinare l’intento nelle registrazioni ordinarie.

### Interrupted scale-down and cgroup ownership

The native fixture saves a desired count of one while both original SDK
tasks are still live. The first run reproduced the startup gap, leaving
indices 1 and 2 in the catalog. Resuming the exact removal then exposed a
second Rust defect. Both tasks had been launched in the configured cgroup
itself and removing index 2 stopped index 1. The pinned Java adapter
already selects a separate cgroup leaf for each instance.

The prepared runtime launch now uses the configured cgroupfs parent and
derives a child from the exact attempt identity. Startup checks ownership
before any daemon operation, resumes removals above the saved desired
count from highest index down and keeps the original durable identities
if cleanup fails. After successful cleanup, it saves the remaining
membership before admitting requests.

The native suite passed in 62.17 seconds with local containerd and crun,
a delegated cgroup and the unchanged Rust SDK. It verifies separate
cgroups, the same PID and attempt identity for surviving index 1, an
invocation on that task after restart, and a second restart that shrinks
to zero while the function remains registered. The source check passed
all nine configured rules and reported 7,306 unresolved references
outside its verified scope.

The containerd-feature library suite passed 1,211 tests with three
ignored native cases. The native run above was enabled separately.

The follow-up native run withheld the departing replica's CNI receipt
across a restart. Startup retained both recorded identities and the
surviving PID. After restoring the receipt, the next startup completed
the shrink and dispatched through the surviving replica. The full
native run, including the subsequent reduction to zero, passed in
61.54 seconds.

### Restart with missing or absent indices

DeepSeek implemented the indexed repair and native fixture. Review moved
codec access, read-only observations, preparation and exact cleanup into
the containerd lifecycle facade. AppState alone updates the durable
catalog and opens admission after publication. An earlier catalog save
reserves new identities before any per-attempt launch. Observing an
unknown in-range attempt leaves the recorded ownership unavailable.

The integrated native run completed in 71.02 seconds with the unchanged
SDK. It started with only index 2 ready, filled index 1, dispatched
through both, and reused both exact tasks at the next startup. When the
task for index 2 was then removed, startup replaced that index and
preserved the PID and attempt identity for index 1. The native run also
included the interrupted shrink, CNI retry and startup save-fault cases.

The source gate passed its nine rules. It reported 7,303 unresolved
references outside the verified scope. The containerd provider remains
private while live scaling and one-shot dispatch are reviewed.

### Live ordinary scaling

DeepSeek implemented the private replica PUT and its native fixture.
Review aligned its durable phases with startup repair and kept physical
drain in the existing pool. The coordinator persists the desired count
before runtime effects. An exact identity becomes durable in Replacing
before launch or removal, so either direction can resume after failure.
A departure uses the existing per-replica deadline. The retained
generation and its ordinary admission continue serving.

The native suite passed in 72.46 seconds with containerd, crun and the
original Rust SDK. The fixture checks registration at zero, a rejected
save before rename, growth to two verified task identities and
dispatch across both, replay of the same count, and shrink to one.
It holds a physical lease on the departing task and observes a
successful invocation on the retained replica before releasing it.
It then withholds the final CNI receipt, verifies that the exact
retiring identity stays durable, and repeats PUT to finish shrinking
to zero while the function remains registered.

The source gate passed the nine configured rules and reported 7,332
unresolved references outside its verified scope. This proof covers
the private ordinary PUT. Public composition, replica status GET
and one-shot dispatch remain separate increments.

### OCI cgroup mode

The OCI path now uses the configured mode. In systemd mode, a slice
becomes `slice:nanofaas:attempt-id`, matching the Java adapter's three-part
format. In cgroupfs mode, the attempt remains a child of the configured
directory. The attempt identity keeps replicas in distinct scopes.

A focused test verifies both string formats. The native cgroupfs suite
passed again in 63.90 seconds with the unchanged SDK. No native systemd
launch was exercised by this suite. The nine source rules passed with
7,332 unresolved references outside the verified scope.

### Ordinary replica status GET

The pinned Java provider reports the number of tracked replicas as
`desiredReplicas`, even when that differs from the persisted scale
target. Its verified partial growth from one to four returns 2/2.
[Java provider oracle](../../tools/java-oracles/container-ordinary-lifecycle/README.md)

Review adjusted DeepSeek's GET proposal to preserve the Java counts.
The snapshot comes from the existing admission membership and durable
attempts. A matching live task and HTTP health response are required for
the ready count. The coordinator releases its locks before probing and
rechecks the target and membership afterward. The GET has a bounded
observation window and performs no lifecycle mutation.

On the previous build, the held-lease test received HTTP 500. The
reviewed native suite passed in 72.03 seconds using the original SDK.
It checks zero with the function still registered, 2/2 while a physical
lease holds the departing task and the catalog target is already one,
and 1/0 after partial cleanup stops the last tracked task. The library
suite passed 1,212 tests with three native cases ignored by default.
All nine source rules passed with 7,344 unresolved references outside
the verified scope.


### Independent readiness and CNI deadlines

The private facade takes separate values for the CNI plugin deadline,
readiness deadline and readiness polling interval. The native fixture
uses the pinned Java defaults for these three settings (30 s, 20 s and
250 ms) with its existing 8 s RPC budget. The delegated cgroupfs daemon
test passed in 65.10 seconds with the original SDK fixture. Public
configuration and the Java stop and availability settings remain to
be wired at their respective call sites.


### Rootless systemd scope check

On a Linux host with cgroup v2 and a running systemd user manager, crun
1.8.1 started two rootless OCI bundles using the same cgroup path format
as the Rust provider. The processes reported distinct scope paths
ending in `nanofaas-nanofaas-probe-<attempt>.scope/container`. This check
exercises scope placement by crun. The native containerd suite above
uses cgroupfs.

Run with `crun`, a static `busybox` and Python 3 on PATH. The test removes
the cgroup namespace from the diagnostic process so it can report the
actual host cgroup path.

```sh
set -eu
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
cd "$scratch"
crun spec --rootless
mkdir -p rootfs/bin
cp "$(command -v busybox)" rootfs/bin/
for attempt in "$$-first" "$$-second"; do
  python3 - "$attempt" <<'PYTHON'
import json
import sys
from pathlib import Path

path = Path("config.json")
doc = json.loads(path.read_text())
doc["process"]["terminal"] = False
doc["process"]["args"] = ["/bin/busybox", "cat", "/proc/self/cgroup"]
doc["linux"]["namespaces"] = [
    ns for ns in doc["linux"]["namespaces"] if ns["type"] != "cgroup"
]
doc["linux"]["cgroupsPath"] = f"user.slice:nanofaas:nanofaas-probe-{sys.argv[1]}"
path.write_text(json.dumps(doc))
PYTHON
  actual=$(crun --root "$scratch/crun" --systemd-cgroup run "nano-$attempt")
  case "$actual" in
    */"nanofaas-nanofaas-probe-$attempt.scope/container") ;;
    *) printf '%s\n' "$actual" >&2; exit 1 ;;
  esac
done
```

### Private one-shot dispatch

The native fixture starts the unchanged SDK, registers a zero-replica
function, and installs the exact runtime slot in the private composition.
It invokes through the public HTTP router. A completed result leaves its
physical slot occupied. A successor is refused until observation of the
matching RELEASED receipt, and an observation for a different attempt
cannot free the slot. The next invocation succeeds after release. A
separate test uses two slots to verify that the same execution cannot
reserve the other replica while it has a reservation or a sent dispatch.

The reviewed admission type keeps ordinary pools and one-shot slots in
distinct variants. Only the provider facade may import the shared slot
primitive. The architecture fixture demonstrates that re-exporting it
fails. Public one-shot lifecycle and automatic receipt observation
remain separate increments. Reuse the delegated daemon and SDK rootfs
procedure above to reproduce the native fixture.

The native suite passed in 73.47 seconds. The library suite passed 1,213
tests with three ignored. All nine source rules and 470 dependency
profiles passed. The source analyzer reported 7,384 unresolved references
outside its verified scope.

### Independent task stop deadline

In the pinned `containerd-java` 0.25.0, `ContainersServiceImpl.terminate`
passes `stopTimeout` to each task exit wait, after SIGTERM and after
SIGKILL. This can be inspected with
`javap -p -c -cp containerd-java-0.25.0.jar io.nanofaas.containerd.internal.ContainersServiceImpl`.
Rust now takes separate exit and RPC budgets. The ordinary RPC budget
still bounds metadata reads, signal RPCs and resource deletion. The
private native fixture uses the Java default of 10 seconds for task
exit and keeps its existing 8-second RPC budget.

The transport fixture checks distinct gRPC deadlines for both signals
and waits. It also checks that only wait expiry escalates to SIGKILL and
that an ambiguous RPC result leaves the caller responsible for cleanup.
All 38 transport tests passed with two native cases ignored by default.
The control-plane native suite passed in 75.38 seconds with the original
SDK. All nine source rules and 470 dependency profiles passed. The
source analyzer reported 7,384 unresolved references outside its
verified scope.


### Listener configuration

The Java deployment guide advertises `NANOFAAS_CONTAINERD_BINDHOST`.
The pinned provider binds this property into its configuration record
and has no production consumer for it. In Rust, `--listen ADDR`
configures the control-plane API listener. The containerd deployment
uses the observed CNI address for each function endpoint. This keeps
listener ownership with the server and replica addressing with the
provider. [Java issue #344](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/344)

### Callback injection at replica launch

The containerd facade passes its configured callback base URL through
the shared function runtime environment builder. The reserved
`CALLBACK_URL` submitted with a function cannot override the provider
setting.

The BusyBox process in the native registration fixture checks the
environment before starting its readiness endpoint. Before wiring the
setting, the fixture timed out awaiting the final catalog save. With
the configured value injected, the delegated native suite passed in
85.68 seconds, including the original SDK fixture. No callback delivery
was required for this environment check.

### Configured CPU affinity

The private containerd facade passes its configured cpuset into the
existing OCI CPU resource builder. The configuration value takes
precedence when specified. Blank configuration leaves any existing
attempt override in place. The targeted test checks the encoded
`linux.resources.cpu.cpus` field and the cgroup path for configured,
blank and absent inputs. The local user scope delegates CPU, memory
and PID controllers. Applying the cpuset in the kernel still needs a
native run with the cpuset controller delegated.


### Automatic receipt observation

The private containerd composition starts at most one observer. Sending
an attempt wakes it through the slot's shared notification. The observer
clones only sent slots and awaits receipt requests outside the
membership and slot locks. The same incarnation, execution and attempt
must return RELEASED before the slot can reopen. Shutdown fences
installed slots, rejects later installation and cancels and joins the
observer, including a request in flight.

Local HTTP fixtures verify idle behavior, a dropped dispatched lease,
inexact receipts, one physical owner per execution, in-flight
cancellation and shutdown before installation. The native suite passed
in 75.19 seconds and exercised automatic reopening through the unchanged
SDK. The library suite passed 1,220 tests with four ignored by default.
All nine source rules and 470 dependency profiles passed. The source
analyzer reported 7,450 unresolved references outside its verified
scope. Private registration still installs the tested slot via a fixture.

### Ordinary containerd composition outside tests

The Linux `containerd-backend` feature compiles the ordinary application
composition, including durable registration, recovery, scale, remove
and invocation dispatch. The binary's startup selection still needs
to construct the provider. The module selection tool keeps containerd
outside the public recipe set. The one-shot setup and receipt observer
remain private test paths.

The preview reuses the already locked Reqwest HTTP readiness client.
Its allowlist applies to the private Cargo feature. The dependency
fixtures verify the default core and Kubernetes boundaries separately.
No Kubernetes library enters the private normal/build dependency
selection.

With `protoc` available, the compile check can be run with the pinned
toolchain and cached Cargo dependencies.

```sh
cargo check --locked --offline -p nanofaas-control-plane \
  --no-default-features --features containerd-backend --bin nanofaas-control-plane
cargo tree --locked --offline -p nanofaas-control-plane \
  --no-default-features --features containerd-backend -e normal,build
sh scripts/check_architecture.sh
```

The core, containerd, containerd with autoscaler and sync queue, and
the separate Docker and Kubernetes autoscaler profiles compiled.
Containerd continues to accept explicit scaling only. The library
suite passed 1,223 tests with four ignored by default. All nine source
rules and 470 dependency profiles passed. The source analyzer reported
7,468 unresolved references outside its verified scope.
The delegated native regression suite passed in 75.26 seconds with
the original SDK fixture.

### Avvio dal binario reale

La variante di processo riusa containerd, il registro locale, CNI e
la rootfs SDK della fixture delegata. Esegue il binario con un catalogo
proprio e verifica registrazione a zero repliche, scale a due,
invocazione, riavvio del control plane con lo stesso daemon e le
stesse identità, scale a una replica e cancellazione definitiva.
Richiede Python 3 e i percorsi della fixture nativa descritti sopra.

```sh
cargo build --locked --offline -p nanofaas-control-plane \
  --no-default-features --features containerd-backend --bin nanofaas-control-plane
NANOFAAS_NATIVE_CONTROL_PLANE=1 NANOFAAS_NATIVE_RESTART=0 \
  NANOFAAS_NATIVE_CONTROL_PLANE_BINARY="$binary" \
  NANOFAAS_NATIVE_CONTAINERD_INSPECTOR="$inspector" \
  NANOFAAS_NATIVE_ONE_SHOT_ROOTFS="$rootfs" \
  sh tools/containerd-transport-probe/tests/native-delegated.sh "$containerd"
```

`binary` è il percorso assoluto dell’eseguibile appena compilato.
Impostando `NANOFAAS_NATIVE_CONTAINERD_INSPECTOR` sul percorso assoluto
del [probe diagnostico](../../tools/containerd-transport-probe/README.md),
la fixture interroga anche il daemon. Verifica gli stessi ID e PID
all'avvio dopo il riavvio del control plane, la sola replica attesa dopo
la riduzione e l'assenza di container dopo il DELETE. Il probe è stato
verificato separatamente su un task SDK reale, anche dopo aver riavviato
il daemon, e resta esterno al binario del control plane.

Il binario iniziale `c53cfd0` rifiutava il selettore prima di servire
`/actuator/health`. La configurazione revisionata ora permette
`nanofaas.deployment.default-backend=containerd` nel profilo privato
Linux. La prova nativa con containerd 2.2.2, crun e lo SDK Rust
originale ha verificato `0 → 2 → 1`, invocazioni con risposta HTTP
200, conservazione dei PID dopo il riavvio del control plane e
inventario vuoto dopo `DELETE` con risposta HTTP 204.

La decisione di composizione avviene prima di aprire i listener. La
selezione richiede un catalogo durevole e una build priva di altri
provider deployment. La verifica di disponibilità del daemon avviene
al momento della registrazione gestita, con un timeout distinto da
quello usato dalle altre RPC. Con socket assente, una prova di
processo ha osservato health 200, registrazione EXTERNAL 201 e rifiuto
della registrazione gestita senza una voce residua nel catalogo.

La modalità one-shot e l’esposizione tramite le ricette pubbliche
restano in lavorazione. La prova con socket assente non esercita il
fallback Java di una richiesta DEPLOYMENT con un endpoint di riserva.


### Registrazione one-shot nella composizione dei test

Il coordinatore salva l’identità con intento di pulizia prima delle
operazioni sul daemon. Il provider costruisce gli slot dalle repliche
pronte soltanto dopo una prova SDK di incarnazione inattiva. Il
coordinatore salva l’intento `Desired` e poi pubblica gli slot tramite
l’ammissione del provider. Gli slot riusano il singolo osservatore.
Una chiusura dell’ammissione dopo il salvataggio lascia i record durevoli
intatti. Un errore prima del salvataggio finale usa la compensazione
esistente sugli attempt esatti.

La fixture delegata con SDK originale attraversa la registrazione
HTTP, legge l’identità pubblicata dal catalogo, verifica il rifiuto
con slot già riservato e invoca due volte attraverso il router. La
risposta a `/health` da sola non certifica uno slot. La fixture usa
BusyBox per verificare il rifiuto senza prova SDK e controlla che
catalogo, percorsi CNI e ricevute tornino allo stato precedente.

Il teardown della fixture usa direttamente l’identità salvata. Il
recupero dopo riavvio, lo scaling, il DELETE one-shot e l’attivazione
nel binario sono fasi successive.


### Riadottare repliche one-shot al riavvio

La composizione dei test riusa la lettura delle identità pubblicate e
verifica proprietà del container, task, CNI e readiness. Richiede un
insieme completo con intento `Desired`, indici attesi e prova SDK di
incarnazione inattiva per ogni replica. Gli slot riusano la stessa
costruzione della registrazione e vengono pubblicati insieme, dopo
l’eventuale salvataggio degli endpoint aggiornati. Un errore di prova
lascia indisponibile l’intera funzione senza sostituire i task.

La prova nativa ricrea il control plane e verifica lo stesso record
durevole, PID e incarnazione della replica. L’invocazione che sul ramo
precedente restituiva 409 torna a rispondere 200. Un secondo caso
presenta un task BusyBox vivo con identità valida e health positiva
ma privo della prova SDK. La funzione restituisce 409, il catalogo è
identico byte per byte e il PID resta in esecuzione.


### DELETE one-shot nella composizione dei test

Il DELETE verifica gli ID nel catalogo e chiude gli slot all’ammissione.
Le lease rimangono di proprietà degli slot anche se l’attesa scade.
Il coordinatore salva l’intento `Cleanup` solo dopo il drain e poi usa
la pulizia ripetibile del provider. In assenza di slot, un task vivo
richiede una prova positiva di inattività SDK. L’assenza del task o uno
stato verificato in cui non può eseguire handler permette la pulizia
delle risorse ancora tracciate.

La fixture mantiene una lease riservata durante il DELETE e verifica
che task e record `Desired` restino intatti mentre la richiesta
attende. Dopo il rilascio, verifica HTTP 204, catalogo vuoto, task
assente e rilascio di percorsi e ricevute CNI. Un task vivo privo
della prova SDK resta registrato e riceve HTTP 503 al DELETE.


### Crescita one-shot nella composizione dei test

Il PUT esplicito riusa la riserva `Replacing` durevole per ogni nuovo
attempt. Il nuovo gruppo ottiene la prova SDK di inattività prima del
salvataggio `Published`. L’ammissione aggiunge soltanto i nuovi slot
all’osservatore già attivo. Gli slot e le lease precedenti restano
utilizzabili anche se il primo salvataggio fallisce.

Una crescita interrotta prima della pubblicazione conserva le identità
`Replacing`. Il PUT può riprendere gli attempt nello stesso processo.
Al riavvio, la riadozione richiede ancora un insieme completo pubblicato.
La funzione resta indisponibile se il gruppo era incompleto, e DELETE
può esaminare le identità esatte, inclusi gli attempt privi di slot.

La prova nativa riserva l’unica lease, induce un errore prima del
salvataggio e ripete il PUT da una a due repliche. Verifica PID e
identità originali, capacità del nuovo slot, PUT ripetibile e DELETE
che rimuove entrambi i task.


### Riduzione one-shot nella composizione dei test

Il PUT seleziona gli indici in uscita e verifica le repliche da
conservare. Chiude all’ammissione solo le repliche in uscita e attende
le loro lease prima di salvare il nuovo conteggio. Riusa la pulizia
esatta del provider e ritira ogni slot dopo aver salvato la rimozione.
Un errore prima del salvataggio lascia il conteggio precedente
nel catalogo. Il PUT si può ripetere sullo stesso insieme drenato.

La prova nativa tiene una lease su entrambe le repliche durante il
passaggio da due a una. Verifica che il conteggio resti due durante
il drain e che la lease, il PID e l’identità della replica superstite
siano preservati. Induce anche un errore prima del salvataggio
della riduzione a zero. Il retry rimuove il task e le risorse CNI,
conserva la registrazione e risponde ancora 503 all’invocazione
dopo il riavvio. La ripresa di una riduzione interrotta dopo la
scrittura del conteggio rimane indisponibile finché il recupero
non sa riconciliare gli attempt in eccesso.


### Riattivazione one-shot da zero

La registrazione a zero salva un record `Desired` senza tentativi e
senza contattare il daemon. Un PUT positivo sulla registrazione vuota
riusa la riserva durevole, la prova SDK e la pubblicazione degli slot
dopo il salvataggio. Funziona sia con l’ammissione vuota rimasta dopo
la riduzione sia con una nuova ammissione creata al riavvio. L’endpoint
pubblicato è quello del nuovo attempt.

La fixture verifica entrambi i passaggi da zero a uno, una nuova
identità fisica, la risposta dell’SDK originale, il PUT idempotente e
il ritorno a zero. Verifica inoltre la registrazione vuota con socket
del daemon assente e senza nuovi percorsi o ricevute CNI.


### Recupero degli scaling one-shot interrotti

La ripresa riusa il piano delle repliche a catalogo. Prima di
rimuovere o sostituire identità, verifica l’inattività SDK di ogni
task vivo della funzione, inclusi gli indici in uscita. Un task
di proprietà incerta o privo di prova lascia l’intera funzione
indisponibile e conserva le risorse. Un indice mancante o un task
fermo può essere sostituito dopo la riserva durevole. La membership
apre solo dopo la prova del gruppo e il salvataggio finale.

La prova nativa parte da una crescita interrotta dopo la scrittura
del conteggio e prima della riserva. Induce un errore al salvataggio
della riserva e verifica che catalogo e risorse restino intatti.
Al tentativo successivo ripristina entrambe le repliche con il PID
originale ancora attivo. Una riduzione interrotta rimuove soltanto
l’indice in eccesso. La fixture usa anche un task vivo senza prova
SDK per verificare che una crescita mancata non inneschi riparazioni.


### Ciclo one-shot eseguito dal binario Linux

Il binario compilato con `containerd-backend` abilita la modalità
quando il provider containerd è selezionato e la funzione imposta
`NANOFAAS_ONE_SHOT_PROFILE=true`. La modalità ordinaria usa la stessa
build. L’osservatore delle ricevute viene avviato con gli slot one-shot
e chiuso con il control plane.

La fixture a processo separato usa `NANOFAAS_NATIVE_ONE_SHOT_PROCESS=1`
con la rootfs SDK originale e il probe di inventario. Verifica
`0 → 2 → 1 → 0 → 1`, ricevute `RELEASED` del tentativo esatto, stessi
ID e PID dopo riavvio del control plane e inventario vuoto dopo
DELETE. Senza la variabile la stessa fixture verifica il ciclo
ordinario. La configurazione core continua a escludere containerd.


### Ricetta containerd su Linux

`recipes/containerd.yaml` compila il binario con il solo modulo
`containerd-deployment-provider`. Il manifest identifica il modulo
pubblico e Cargo attiva il trasporto attraverso `containerd-backend`.

```sh
cargo run --locked --offline -p xtask -- recipe assemble \
  --recipe recipes/containerd.yaml --output dist-containerd
```

Per eseguirlo, imposta `NANOFAAS_DEPLOYMENT_DEFAULTBACKEND=containerd`,
configura il socket containerd e la rete CNI e usa un catalogo
persistente. Le opzioni sono descritte in
[Avvio dal binario reale](#avvio-dal-binario-reale). La selezione
esclude Docker e Kubernetes. Core e preset Java mantengono le
rispettive selezioni.
