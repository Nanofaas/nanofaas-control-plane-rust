# One-shot offload actuation

A Unix unit test runs the real application catalog coordinator against a fake
Docker Engine and loopback runtime. The first scale fails, leaving admission
closed and READY unavailable. Retrying the same finalized auction scales from
one to two replicas and uses the resulting runtime observations to publish an
immutable local/cloud picker. A draw in each range verifies the picker while
the logical admission gate is still closed. READY access remains closed during
preparation and opens after catalog publication. Completing the handshake
stage with no peer grants keeps cloud as the fallback. The existing peer
protocol test separately verifies that only acknowledged grants enter the
outbound picker.

The epoch owner sorts decreases before increases using the registered desired
counts. It retains preparation capabilities across a failed scale. Catalog
publication is replayable for the same current capability, since a cancelled
waiter cannot cancel the owned mutation. A replay neither changes capacity
again nor revives a superseded generation or epoch. The draft and picker share
the immutable local plan until the final picker is built.

The actuator records each function generation before submitting a resize.
Retirement first withdraws routing and READY, then releases every attempted
resize through the catalog, including a failed preparation with no ready
receipt. The catalog waits for logical attempts to drain, persists zero as the
desired count, and confirms Docker removal before releasing capacity. For
each generation, a retirement records the highest retired epoch. That
fences delayed prepares without resetting a different active epoch. Repeating
a retirement completes pending cleanup or returns success without changing
capacity again.

The Docker fixture covers retirement after a failed scale, retry by the
current owner after a later epoch was retired, rejection of delayed prepares,
and acquisition by a subsequent epoch. The catalog fixture separately
verifies that retirement waits for an occupied slot and rejects stale
publication after release.

The catalog gives each epoch a monotonic deadline. A retry of the same epoch
cannot extend it. A prepare that expires during the catalog save leaves the
committed desired count pending and skips the Docker write. Publication
requires an unexpired lease. After a successful publication the existing
capacity and provider admission gates both reject new work at expiry while
already acquired capacity can drain. Routing and READY are unavailable after
the same deadline. A subsequent epoch cannot take over an expired lease
until retirement succeeds.

The local fixture advances Tokio's virtual clock across the deadline during
a blocked catalog save, before publication and after publication. It checks
Docker requests, queue capacity, physical admission and retirement.

```sh
cargo test --locked --offline -p nanofaas-control-plane --lib docker_engine_tests
cargo test --locked --offline -p nanofaas-control-plane --lib offload_
sh scripts/check_architecture.sh
```

The actuator is compiled only in Unix tests. Production scheduling and
automatic invocation of retirement on expiry remain to be wired.


## Scambio di readiness V2

Il driver usa lo stesso orologio monotono dell’asta e il budget di
preparazione del lifecycle. La finestra delle ricevute termina alla
scadenza dell’epoca. I test Docker collegano profilo HTTP, Oracle, asta,
ammissioni locali e READY attraverso un canale limitato. La prova a
tempo virtuale scambia un’assegnazione ridotta da tre a due unità, perde
la risposta a READY_ACK e verifica i ritentativi con gli stessi byte a
distanza di 20 ms. Il venditore conserva le due unità confermate e il
compratore non apre la rotta peer. Il caso con risposta apre la rotta
per le due unità. Il driver è compilato nei test locali.

```sh
cargo test --locked --offline -p nanofaas-control-plane --features forecasting,offload-profile-api,sync-queue --lib offload_
cargo test --locked --offline -p nanofaas-control-plane --features forecasting,offload-profile-api,sync-queue --lib docker_one_shot
```

La prova `docker_one_shot_successor_retires_expired_candidate_after_cancelled_prepare`
interrompe l’attesa durante un salvataggio già preso in carico dal
catalogo. L’invocazione in corso impedisce la prima pulizia. Dopo
la sua conclusione, anche la cancellazione dell’attesa di rilascio
lascia il catalogo responsabile del comando. Il nuovo tentativo
osserva una sola rimozione fisica, attiva il successore e verifica
che l’epoca ritirata non possa riaprire le ammissioni.


La prova `docker_one_shot_freezes_uploaded_profile_and_app_forecast`
pubblica la configurazione V2 manuale da `PUT /v1/admin/offload/one-shot/config`
su un router montato dal test. Verifica la risposta con la
configurazione installata, il conflitto di revisione, il limite di
8 MiB e il rifiuto della modalità pianificata. La revisione
pubblicata alimenta profilo, forecast e asta. La composizione
del router nel binario resta da collegare.

La fixture HTTP parte senza una sessione assegnata. Una prima
configurazione può essere sostituita dopo una preparazione con etichette
invalide. La prima preparazione manuale valida o il primo avvio
pianificato riuscito fissa sessione e griglia per la vita del servizio,
come in Java. Dopo la preparazione, una richiesta di attivazione con
l’identificativo della sessione precedente incontra un conflitto.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features forecasting,offload-profile-api,sync-queue --lib docker_one_shot
```

La negoziazione V2 usa due servizi di membership Rust su TCP locale.
Il topic `nanofaas.oneshot.v2` porta i batch al coordinatore e restituisce
la ricevuta al mittente. Il test scarta una ricevuta dopo l’accettazione
e completa l’asta dopo il ritentativo degli stessi byte. Lo stub Docker
e il roster di prova rendono il collaudo indipendente da un cluster.
La stessa prova usa anche il topic `nanofaas.oneshot.ready.v2` per
scambiare READY e mantenere il fallback locale quando una ricevuta
non arriva. Una seconda prova installa un grant nel modello di
readiness e fa passare READY e READY_ACK tra due servizi P2P.
Con una ricevuta valida entrambi confermano il grant. Trattenendo la
ricevuta finché l’attesa di risposta sul venditore scade, il compratore
non conferma il grant e il venditore conserva la capacità già impegnata.

La feature privata `offload-runtime-preview` collega il coordinatore,
il catalogo Docker e il trasporto P2P. Il binario monta le rotte
amministrative quando `nanofaas.offload.one-shot.enabled=true`.
Il test di processo verifica il 404 quando l’offload è disabilitato,
lo stato `UNCONFIGURED` all’avvio, un campione di clock valido e
l’uscita pulita a SIGTERM. Usa uno stub per la sonda di versione del
provider e avvia i listener su loopback. La suite include il fallback
diretto con entrambe le code disattivate. Restano da verificare la
parità del dispatch HTTP verso le repliche peer e l’ingresso con
identità verificata. L’avvio pianificato usa il topic
`nanofaas.oneshot.epochs.v2` sullo stesso trasporto P2P.
Una prova tra due servizi TCP verifica una risposta STATUS correlata,
la chiusura dell’ingresso prima della pubblicazione e il limite dei
pacchetti. Il ciclo automatico è collaudato separatamente con un
singolo nodo Docker rootless.

Il controllo Cargo analizza 628 profili risolti, incluse le dipendenze
normali e di build. Nel profilo host verificato, il core ha 110
pacchetti e l’anteprima ne ha 133. Entrambi escludono `kube` e
`k8s-openapi`.

La prova nativa con Docker rootless usa il workload originale
`one-shot-workload` e un profilo sintetico. Registra la funzione,
carica profilo e configurazione, ottiene `NEGOTIATED` e `PREPARED`,
invoca una replica reale e riceve il valore atteso 42. Dopo
SIGTERM il control plane esce con codice 0 e la replica viene rimossa.
La prova con chiave idempotente verifica anche il rifiuto HTTP 400 di un
payload fuori calibrazione alla prima richiesta. Un invio valido con la
stessa chiave può quindi procedere e il successivo replay restituisce lo
stesso esito e ID di esecuzione. La release precedente eseguiva invece
il payload fuori calibrazione e restituiva 43.
Nel campione dopo l’invocazione il control plane occupava 13 052 KiB
di RSS. Il collaudo usa un solo nodo e misura il percorso locale.

```sh
sh scripts/test-offload-preview-native.sh \
  "$test_docker_socket" "$control_plane_package" "$one_shot_workload_archive"
sh scripts/test-offload-preview-native.sh \
  "$test_docker_socket" "$control_plane_package" "$one_shot_workload_archive" scheduled
```

La variante pianificata arma la sessione, attende `PREPARED` senza
invocare le rotte manuali, verifica l’output 42 della replica e il
rilascio dopo SIGTERM.

La variante `mesh` avvia due control plane Rust sullo stesso daemon
Docker rootless dedicato al collaudo. Attende la selezione reciproca nel roster e usa la stessa
sessione e la stessa griglia su entrambi. Ciascun nodo passa per
`NEGOTIATED` e `PREPARED`, invoca la sua replica locale con output
42 e la rilascia allo shutdown. Questa prova esercita il coordinamento
tra i nodi e l’esecuzione locale.

Nel riferimento Java, una destinazione peer
riceve `POST /v1/functions/{name}:invoke` tramite il client HTTP.
Il destinatario distingue il primo hop dell’offload, controlla il
roster corrente, l’incarnazione e l’assegnazione READY del piano.
Il destinatario Rust applica questi controlli prima di scegliere
l’esecuzione locale e ricontrolla il roster al dispatch. La prova
locale chiama il router HTTP del destinatario, osserva l’esecuzione
sulla replica e verifica che non avvenga un altro inoltro. Copre
anche le intestazioni duplicate, l’assegnazione errata e la perdita
del peer dopo la selezione. Il protocollo HTTP usa identificatori
di roster e piano. L’identità del chiamante dipende dal confine di
rete del cluster.

Una prova separata collega due control plane Rust su loopback con
un piano di test in cui l’unica scelta del compratore è il venditore.
La richiesta HTTP raggiunge il venditore, ottiene l’output della sua
replica e genera una sola richiesta backend. Il test ritira poi
il venditore dal roster e verifica il rifiuto del tentativo già
selezionato e il fallback cloud alla selezione successiva. La prova
usa il router reale con un piano già pubblicato e un backend
simulato. La modalità `mesh-forward` esercita anche la ricetta
pianificata su Docker rootless con il workload originale. Un
forecast Oracle asimmetrico fa negoziare al compratore due unità
dal venditore. Il test richiede che entrambe le metà dell’assegnazione
siano READY e che le quote locale e cloud del compratore siano zero.
Verifica poi l’output 42 nella risposta del compratore e lo stato
dell’esecuzione terminale sul venditore. Con `3bdc7ad` entrambi i
nodi hanno riportato PREPARED e sono usciti con codice zero. Docker
ha confermato la rimozione di tutte le repliche gestite.

Una configurazione esplorativa con capacità sia locale sia remota
ha restituito una volta HTTP 503 `RUNTIME_HANDLER_SATURATED` al
compratore. La prova deterministica isola il percorso fra peer.
Resta da ripetere il caso misto e identificare il nodo che rifiuta
la chiamata.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload-runtime-preview,sync-queue --lib offload_ready_assignment_crosses_http_once
```

```sh
sh scripts/test-offload-preview-native.sh \
  "$test_docker_socket" "$control_plane_package" "$one_shot_workload_archive" mesh
sh scripts/test-offload-preview-native.sh \
  "$test_docker_socket" "$control_plane_package" "$one_shot_workload_archive" mesh-forward
```

Il package usa l’eseguibile release della feature privata e lo stesso
packager locale del control plane. Il workload è l’archivio Docker
prodotto dal Dockerfile della ricetta originale.

La release Linux x86-64 della composizione `3bdc7ad` misura
15 405 288 byte per il binario. Il pacchetto Docker locale, comprensivo
dei file runtime, misura 18 707 968 byte nel formato `docker save`.
Dieci campioni a distanza di 100 ms dopo la readiness danno una
mediana VmRSS di 10 384 KiB con one-shot spento e 11 276 KiB con
one-shot acceso. Sono processi a riposo, con catalogo volatile
e senza repliche registrate.

La release locale Linux x86-64 del checkpoint 9051079 misura
14 473 832 byte. Dieci campioni di VmRSS a intervalli di 100 ms
danno una mediana di 9 460 KiB a offload disabilitato e 10 344 KiB
a offload abilitato. Entrambi i
processi sono a riposo, con catalogo volatile e senza repliche
registrate. Per riprodurre la misura si può avviare la release con gli
argomenti di offload_runtime_process.rs, attendere /actuator/health
e leggere VmRSS da /proc/<pid>/status.

```sh
cargo build --release --locked --offline -p nanofaas-control-plane --no-default-features --features offload-runtime-preview --bin nanofaas-control-plane
cargo check --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload-runtime-preview --bin nanofaas-control-plane
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload-runtime-preview --lib
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload-runtime-preview --test offload_runtime_process
python3 scripts/check_architecture_dependencies.py
```

Per riprodurre anche la prova con un inbox V2 a un solo posto:

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib v2_auction_receipts_cross_the_owned_p2p_services
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib v2_ready_ack_can_commit_the_seller_without_confirming_the_buyer
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features forecasting,offload-profile-api,sync-queue \
  --lib docker_one_shot_freezes_uploaded_profile_and_app_forecast
```

La prova mirata verifica `[0]` quando l’inbox è pieno o non è pubblicato
e `[1]` per un batch Java V2 accettato dal RoundInbox.

La stessa prova
interrompe l’attivazione dopo l’apertura del percorso locale, mentre
READY è in attesa. Il nuovo tentativo riprende la stessa epoca e
restituisce `DEGRADED` quando la risposta del peer va persa, anche
con tutte le repliche locali pronte. Una ripetizione restituisce
lo stesso piano dopo la scadenza delle ricevute, senza rete o nuove
mutazioni. La prova di rollover senza peer verifica `PREPARED` e
i conteggi delle repliche.

La prova `docker_one_shot_service_completes_after_the_last_activation_waiter_disconnects`
usa il task proprietario del lifecycle. Interrompe l’unico attendente
durante il salvataggio del catalogo e osserva le ammissioni riaperte
prima di chiedere il risultato. Due chiamanti ricevono lo stesso
oggetto risultato e una sola espansione fisica. La prova verifica
anche che una nuova epoca sostituisca l’esito interrogabile e che
uno shutdown con invocazione in corso possa essere ritentato.
Il servizio è compilato nei test locali.

Con `forecasting,offload-profile-api` la disconnessione interrompe la
richiesta HTTP `POST .../sessions/{session}/epochs/{epoch}/activate`.
Due replay ricevono lo stesso oggetto JSON, incluso `preparedAt`, e
le richieste per altre sessioni o epoche sostituite ricevono 409.
Un’epoca predisposta ma scaduta restituisce `FAILED` con lo stesso
esito al replay, senza invii al Docker Engine. Il router restituisce
il piano, i conteggi, l’esito e le [osservazioni per
assegnazione](#diagnostica-per-assegnazione).

`docker_one_shot_prepares_and_activates_from_http` monta il router
della sessione con una vista peer simulata. Installa una configurazione
valida, verifica il rifiuto di etichette fuori griglia e negozia
un’epoca usando il profilo e il forecast Oracle. La prima
negoziazione, senza preparazioni residue, non modifica Docker.
`activate` pubblica la replica pronta. Il
test prepara poi il successore e cambia la vista peer prima di
attivarlo. La risposta è `FAILED` e conta gli stessi comandi Docker.

`docker_one_shot_uses_local_fallback_when_ewma_has_no_samples`
usa la stessa sequenza HTTP con EWMA senza campioni. Verifica
il bit `localFallback`, la replica pronta e la scelta locale
prima del cloud. La prova d’asta mista mantiene le ricevute delle
fasi per due round: il nodo in fallback mantiene le proprie
repliche mentre gli altri due scambiano capacità fra loro.
I test dell’allocatore esercitano costi eterogenei e il limite
del numero di repliche. Un Oracle incompleto resta un errore.

Lo stesso router espone `GET /v1/admin/offload/one-shot/status`.
Le prove leggono le generazioni prima della configurazione e
osservano il piano durante la negoziazione del successore, dopo
una nuova revisione e alla scadenza monotona. La prova con il
salvataggio del catalogo sospeso verifica che la lettura risponda
anche durante l’attivazione. Gli indirizzi nel JSON provengono
dalla vista dell’adattatore; un’identità senza URI non diventa
un endpoint pubblicato.

`PUT /v1/admin/offload/one-shot/clock-health` aggiorna
`clockHealthy` senza attendere il task della sessione. Le prove
HTTP esercitano offset anche negativi, timestamp futuri o fuori
ordine e scrittura durante il salvataggio del catalogo sospeso.
La prova deterministica confronta i bordi con il monitor Java
della baseline `8a681ff4`: ±100 ms e cinque minuti sono inclusi,
e un timestamp ripetuto perde comunque freschezza. Soglia e
durata massima sono fornite all’avvio del servizio. Nei test
corrispondono a quelle delle ricette locali Java.

La prova `docker_one_shot_driver_keeps_routes_until_successor_activation`
legge il vecchio piano dopo la preparazione del successore. Durante
il salvataggio del nuovo piano osserva la rotta di coda locale per
gli originali e per un hop precedente da un peer corrente. Rifiuta
una generazione diversa e un hop della nuova epoca ancora inattiva.
Lo shutdown ritira la rotta prima del rilascio del catalogo. La prova
con profilo e Oracle legge il piano locale mentre READY è sospeso
e verifica che la selezione cessi al termine della finestra di grazia.

La prova `offload_cloud_dispatch_and_direct_fallback_keep_origin_id`
invia HTTP al cloud simulato con l’unico slot locale occupato.
Prima del piano attivo, la rotta usa l’identità locale e l’epoca
`0`. L’assenza di identità rifiuta la rotta. Dopo la pubblicazione
del piano, la verifica al dispatch rifiuta il riferimento precedente
e le nuove richieste seguono il piano. Durante il drain non partono
nuovi invii cloud.

La stessa prova cambia l’URI cloud fra le revisioni 1 e 2.
Verifica che una scelta senza piano basata sulla revisione 1
venga rifiutata se tenta l’invio dopo la modifica. Un piano
ancora valido mantiene la revisione 1 e il relativo URI. Alla
scadenza del piano la selezione usa l’URI della revisione 2.
Verifica che il proprio identificativo rimanga nella risposta
pubblica e che l’identificativo del destinatario sia riportato a
parte. La ripetizione con la stessa chiave legge il risultato
archiviato. Un 503 del cloud mantiene la risposta di saturazione
senza ritentare, anche se la funzione locale ha retry configurati.
Il test del parser del gateway distingue un 404 marcato come risposta della
funzione da un 404 di registrazione e conserva `Retry-After` per
un 503 senza envelope.

Con `LOCAL_THEN_CLOUD`, la prova diretta occupa l’unico slot e
verifica una sola chiamata cloud, seguita da una chiamata locale
dopo il rilascio. Le prove delle code tengono un ticket già
accettato mentre il successivo rifiuto per profondità usa il cloud.
La chiave del fallback riproduce lo stesso esito e il ticket
accettato raggiunge solo l’endpoint locale.


## Rilascio amministrativo

`POST /v1/admin/offload/one-shot/drain-and-release` restituisce
`false` durante un impegno attivo o mentre il rilascio fisico
è incompleto. La negoziazione che occupa il permesso di
preparazione produce 409. Durante l’attivazione fisica la
richiesta riceve subito `false`.

Scaduto l’impegno, il task della sessione ritira rotte e
ricevute. Se un’invocazione occupa ancora la capacità, il
catalogo conserva la proprietà della replica e il client
può ritentare. Il completamento restituisce `true`, ripristina
la capacità configurata e lascia attiva la configurazione.
Il replay dell’attivazione ritirata produce 409 e il vincolo
di monotonicità continua a valere.
[Riproduzione Java #332](../../tools/java-oracles/one-shot-drain-activation/README.md)

Le fixture HTTP con Oracle ed EWMA coprono l’impegno ancora
valido, il tentativo concorrente con la negoziazione, la lease
in corso, il successivo rilascio e il replay. La fixture con
salvataggio del catalogo sospeso verifica la risposta durante
l’attivazione. Peer e Docker Engine sono simulati in locale.


## Eventi di epoca

`GET /v1/admin/offload/one-shot/epochs/{epoch}/events` restituisce
`schemaVersion`, `contentHash` ed `entries`. Il cursore è crescente
per il nodo e l’archivio in memoria conserva al massimo 10.000 eventi.
`after` è esclusivo e vale 0 per default. `limit` vale 100 per default
e accetta da 1 a 1000 voci. Il digest SHA-256 copre i byte JSON esatti
di `entries`.

Il task della sessione registra le fasi accettate della negoziazione
e dell’attivazione V2 manuale prima di pubblicare l’esito. Solo una
attivazione `PREPARED` produce un campione completo. Il tempo del
campione somma il lavoro di negoziazione e, quando presente, quello
di attivazione. L’attesa fra le due chiamate resta fuori dalla misura.
Un replay dell’attivazione riusa l’esito e lascia invariata la pagina.

DeepSeek via Claude Code `--effort xhigh` ha preparato la coda
limitata e la fixture per l’eviction. Il file originale aveva SHA-256
`f619febb11eb39a686961ee8396f8d7fdf1faea9bda8833c309934956ec9adec`.
Codex ha rivisto l’ordine
di append ed eviction, ha collegato il lifecycle e ha tenuto
la serializzazione fuori dal lock. La fixture HTTP simula Docker
Engine e i peer, verifica handshake V2, cursori, digest ed esiti.
Il confronto dei byte usa un record con timestamp `.120Z` serializzato
con Jackson 3.1.8 e il layout di `EpochEventStore` del commit Java
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. La prova riguarda quella
fixture e il router locale.

```sh
cargo test --locked --offline -p nanofaas-control-plane --features forecasting,offload-profile-api,sync-queue --lib offload_
cargo test --locked --offline -p nanofaas-control-plane --features forecasting,offload-profile-api,sync-queue --lib docker_one_shot
```


## Diagnostica per assegnazione

Il report di attivazione V2 espone `diagnostics` in ordine di ID.
Le quantità negoziate e confermate sono in quanta di flusso.
`residualCloudRate` è il flusso in richieste al secondo letto dal
piano finalizzato per la funzione. Il tempo monotono parte dalla
preparazione fisica. Il report osserva lo stato alla finalizzazione,
e il replay legge lo stesso snapshot.

Un compratore apre la rotta solo dopo una risposta valida al proprio
ACK. Il venditore può aver ricevuto l’ACK anche quando il compratore
ha perso la risposta. La prova a tempo virtuale copre i due lati con
una conferma parziale, perdita della risposta e ritentativi. Un’altra
prova verifica che il rifiuto si applichi soltanto alle assegnazioni
contenute nei byte inviati, anche se nel frattempo è arrivato un
ulteriore READY.

L’adattatore locale rappresenta l’assenza di risposta come `TIMEOUT`,
il rifiuto esplicito come `PEER_REFUSED` e una risposta malformata
come `TRANSPORT_ERROR`. Il simulatore usa `None` anche per le
risposte perse. Il trasporto operativo dovrà rendere disponibili
eventuali errori di connessione distinti dall’assenza di risposta.

La prova del report HTTP controlla i 23 campi JSON con uno snapshot
sintetico. Per lo stesso campione di ACK perso, il record
`PlanActivation.AssignmentDiagnostic` estratto dal commit Java
`8a681ff4a83badd28f8350f68f227737e8cb5ce8` ha prodotto gli stessi
valori con Jackson 3.1.8. Le prove del protocollo usano due peer
simulati in locale.
DeepSeek via Claude Code `--effort xhigh` ha preparato il mapping dei
campi (SHA-256 del file originale
`d9c88bbb168e487bf8e599fa0dd4e95c8462feb5a5402f142156785e70093e09`).
Codex ha verificato il mapping rispetto al record Java, ha riusato il
timestamp già formattato nel report e ha lasciato diagnosi e timeout
nel driver READY/ACK.

```sh
cargo test --locked --offline -p nanofaas-control-plane --features forecasting,offload-profile-api,sync-queue --lib offload_
cargo test --locked --offline -p nanofaas-control-plane --features forecasting,offload-profile-api,sync-queue --lib confirmation_retries_without_routing
cargo test --locked --offline -p nanofaas-control-plane --features forecasting,offload-profile-api,sync-queue --lib docker_one_shot
```


## Pianificazione V2

Il codec di `nanofaas.oneshot.epochs.v2` valida messaggi `PROPOSE`,
`STATUS_REQUEST` e `STATUS` entro 8 KiB. La griglia UTC identifica
le epoche. Il tempo di attivazione è relativo al momento in
cui il nodo accetta la proposta, misurato con l’orologio monotono locale.

La macchina di stato acquisisce una sola volta una proposta contigua.
Per un salto richiede una risposta `STATUS` dal peer proponente e
ricontrolla identità, incarnazione, sessione, epoca e griglia al ritorno.
Il recupero usa il lead time locale. Disarmo o acquisizione di un’epoca
contigua rilasciano il future del probe. Java può mantenere due probe
in corso e ne annulla soltanto uno al disarmo.
[Issue Java #333 e riproduzione](../../tools/java-oracles/one-shot-status-overlap/README.md)

Le fixture usano un orologio virtuale e peer simulati. Verificano
propagazione su tre nodi, deduplicazione, attivazione e successore
sul clock monotono, recupero con peer corrente e cancellazione sia
alla sostituzione sia al disarmo. Il modulo non ha un task proprio.

Il router di test con adattatore peer esplicito monta
`POST /v1/admin/offload/one-shot/sessions/{session}/start` e
pubblica `automaticArmed`. Il task della sessione usa il timestamp
monotono del claim per preparare e attivare tramite il lifecycle
esistente. Il recupero richiede il rilascio fisico prima di preparare
la nuova epoca. Un singolo inoltro concorrente per epoca usa fino
alla concorrenza configurata e al massimo tre tentativi per peer.
Il canale di ingresso limitato a 16 elementi risponde con rifiuto
quando è pieno. I duplicati e le richieste STATUS ricevono risposta
anche mentre è in corso un’attesa dell’asta o del catalogo.

Il recupero registra gli esiti di prepare e activate. Dopo un
rilascio riuscito, prima della nuova preparazione, registra anche
`CATCH_UP_SKIPPED_N` con identità `unbound`, campione censurato e
durata zero. Il conteggio usa la precedente negoziazione ammessa
dal coordinatore, anche se l’asta è poi fallita. Il suo watermark è
diagnostico e il lifecycle conserva il proprio vincolo di staging.

DeepSeek via Claude Code `--effort xhigh` ha preparato il formato
del campione (SHA-256 del file originale
`f8788e07c002393dc7076834a3e2412482d2785510ec2b6de5d5f642820e92a2`).
Codex ha rivisto le prove, ha mantenuto gli altri stati come stringhe
prese in prestito e ha collegato il campione al completamento del
rilascio. La fixture attende il passaggio da 0 a 3, tiene sospesa la
risposta STATUS fino alla scadenza del vecchio impegno e verifica
`CATCH_UP_SKIPPED_2` nel log HTTP.

Il riesame DeepSeek via Claude Code `--effort xhigh` ha evidenziato
che un rilascio incompleto durante il recupero può bloccare le
preparazioni successive. Il task ora ritenta il rilascio prima
di una nuova preparazione se le ammissioni sono ancora bloccate.
Il completamento dell’attivazione avanza il timer anche quando
l’epoca fallisce o il suo ticket è già stato ritirato.

La fixture HTTP con Docker simulato verifica avvio idempotente,
negoziazione senza mutazioni fisiche, attivazione dal timer e
disarmo tornando alla modalità manuale. Con il probe di
readiness sospeso verifica STATUS, replay della proposta e rifiuto
della proposta successiva durante l’attivazione. Composizione del
binario e trasporto P2P reale restano da collegare.

DeepSeek via Claude Code `--effort xhigh` ha preparato il codec
e le fixture (SHA-256 del file originale
`5c7260ebf6852fa7ea7e314c877b742eb3fa81c3c2effdaaa7362c3d9498d128`).
Codex ha sostituito il visitor manuale con il decoder derivato
e `JsonObject`. I test verificano che campi duplicati, sconosciuti
o mancanti siano rifiutati. La validazione del ritardo massimo
è condivisa con la macchina di stato.

```sh
cargo test --locked --offline -p nanofaas-control-plane --features forecasting,offload-profile-api,sync-queue --lib offload_
```

## Compilazione fuori dalle fixture

Sul commit `0e06f56` l’upload profili ha un percorso di produzione dietro
`offload-profile-api`. Il servizio d’epoca, il dispatch pianificato e gli
input di calibrazione sono ancora dietro gate di test. Ho isolato due
prove di compilazione su copie temporanee per individuare il lavoro di
integrazione. Le modifiche esplorative ai gate non fanno parte del binario.

| Prova | Risultato |
|---|---|
| Abilitare in una copia i moduli offload e i gate associati di API, stato e invocazione con forecasting, Docker e coda sincrona | Cargo segnala metodi e tipi ancora riservati alle fixture, insieme a due dipendenze disponibili solo durante i test. La prova non avvia il servizio. |
| Compilare in una seconda copia soltanto configurazione, hash, input d’epoca e solutore con `forecasting,offload-profile-api` | Il binario compila dopo aver promosso i metodi di lettura del forecast, gli esiti di compatibilità dei profili e il convertitore delle durate. Il nuovo codice rimane senza chiamanti di produzione in questa prova. |

Il sottoinsieme della seconda prova comprende `flow_units`,
`offload_solver`, `offload_epoch_input`, `offload_workload_hash` e
`offload_settings`. Per ripeterla, abilitare queste dichiarazioni in
`lib.rs` nella copia temporanea, poi i metodi `ForecastWindow`
`duration_nanos`, `identity`, `provider` e `oracle_segments`,
`ServiceProfileStore::compatible` con `ProfileError::Missing` e
`ProfileError::Incompatible`, e `java_json::decimal_seconds_nanos`.
Eseguire `cargo check` sul binario con sole `forecasting,offload-profile-api`.

Per la compilazione del percorso completo restano tre confini:

- **Catalogo e replica.** Il coordinatore possiede `OneShotWindow` e
  `PreparedOneShot` e le transizioni di preparazione, pubblicazione e
  rilascio. Il servizio non deve duplicare la generazione o il registro. La
  riscrittura `test_invocation_endpoint` resta nella fixture. In produzione
  il dispatch usa l’endpoint della lease reale del provider.
- **Asta.** `futures-util` serve all’exchange concorrente. Va collegato
  alla feature che lo usa. Il codec attualmente ottiene `jiff/serde`
  indirettamente da `k8s-openapi` e `kube-client` nei test. Il codec deve
  dichiarare direttamente la capacità che usa oppure serializzare i
  timestamp attraverso il formato esplicito già verificato. Il percorso
  Docker non deve dipendere dal grafo Kubernetes.
- **Startup e arresto.** Una compilazione senza `cfg(test)` non crea da
  sola il servizio. La composizione deve fornire un unico owner per epoca,
  ingress e arresto. L’attuazione distribuita richiede anche il trasporto
  peer reale. La pubblicazione del modulo resta subordinata alle prove
  di processo sulle stesse transizioni già coperte dalle fixture.

Per verificare le feature risolte da Cargo:

```sh
features=forecasting,offload-profile-api,container-deployment-provider,sync-queue
cargo tree --locked --offline --no-default-features --features "$features" \
  -p nanofaas-control-plane -e normal,build,features -i jiff
cargo tree --locked --offline --no-default-features --features "$features" \
  -p nanofaas-control-plane -e normal,build,dev,features -i jiff
```

## Attuazione locale su Docker Engine reale

La prova privata `docker_native_one_shot_epoch_opens_and_retires_real_replicas`
usa Docker Engine 20.10.24 in un namespace locale isolato e l’immagine
costruita con lo stesso eseguibile SDK originale della
[prova one-shot del provider](m4-docker-release-preview.md).
L’asta è deterministica e senza peer. Lo staging rende pronte due repliche
fisiche mentre l’API rifiuta l’invocazione. Dopo la pubblicazione del piano
l’API accetta la stessa richiesta e l’SDK restituisce `37`. Il ritiro
rimuove la route e porta le repliche pronte a zero. La successiva
cancellazione termina con 204. La prova in memoria con Docker simulato
continua a passare separatamente.

Con un daemon locale usa e getta, preparare una rootfs SDK come nella
prova one-shot, con l’eseguibile in `/bin/fixture` e le sue librerie.
Il test crea un catalogo accanto al socket, nella directory privata del
daemon. Il socket e l’immagine devono appartenere allo stesso daemon.

```sh
image_id=$(tar -C "$sdk_rootfs" -cf - . |
  docker --host "unix://$test_docker_socket" import --change 'CMD ["/bin/fixture"]' -)
NANOFAAS_NATIVE_OFFLOAD_DOCKER_SOCKET="$test_docker_socket" \
NANOFAAS_NATIVE_OFFLOAD_IMAGE_ID="$image_id" \
  cargo test --locked --offline --no-default-features \
    --features container-deployment-provider -p nanofaas-control-plane \
    --lib docker_native_one_shot_epoch_opens_and_retires_real_replicas -- --ignored
```

La fixture richiama il lifecycle da un test Rust e usa il router HTTP in
memoria. La configurazione dal binario, lo scambio tra peer, la selezione
instradata del piano e la sua esposizione nelle ricette restano prove distinte.

### Compilazione del percorso di attuazione

Il ramo diagnostico `codex/offload-non-test-compile-probe` (`b4ad722`)
compila il percorso più ampio fuori da `cfg(test)`. Passano tre
controlli distinti sul binario con `cargo check --locked --offline
--no-default-features -p nanofaas-control-plane --bin nanofaas-control-plane`:
core, `--features forecasting,offload-profile-api` e
`--features offload-runtime,sync-queue`. `offload-runtime` è il gate
sperimentale del ramo. Nel suo grafo normale e di build il client Kubernetes
è assente. Le dipendenze `futures-util` e `jiff/serde` sono esplicite nel
profilo sperimentale.

La scadenza della capacità di generazione e quella dell’ammissione
fisica vengono applicate da due owner distinti e fanno parte della stessa
integrazione. La riscrittura degli endpoint rimane confinata alla fixture.
Il ramo è una prova di compilazione con il grafo del servizio ancora privo
dell’avvio dal binario.

Il riferimento Java sceglie la sessione dalla configurazione HTTP e
la rende immutabile dopo la prima preparazione logica accettata o
l’armamento del timer. La composizione privata Rust fissa invece la
sessione alla costruzione. Per conservare il contratto originario, il
nuovo percorso dovrà lasciare quella scelta al proprietario dell’epoca
quando riceve il primo comando valido. Dopodiché la stessa identità deve
fissare configurazione, replay e attivazione, inclusi i comandi tardivi.
L’integrazione dell’owner è in lavorazione con DeepSeek.

## Offload ordinario

La baseline Java usa lo stesso gateway per il piano one-shot e per la
politica ordinaria. In modalità ordinaria, una funzione con `mode: ALWAYS`
può inoltrare subito l’invocazione se il modulo è abilitato e ha un
`targetUrl` valido. Il target della funzione ha precedenza su quello
globale. La pressione della coda sincrona può far inoltrare anche un rifiuto
`DEPTH` o `EST_WAIT`, ma `TIMEOUT` resta una risposta locale. Per le
richieste già inoltrate l’esecuzione resta locale. Il ramo remoto non
consuma uno slot di replica locale e completa attraverso il proprietario
dell’esecuzione già ammessa.

L’anteprima privata `ordinary-offload-preview` implementa `ALWAYS` con
destinazione HTTP o HTTPS impostata sulla funzione. La fixture
`offload_eager_process` avvia due control plane su loopback. Il primo ha
una funzione LOCAL con `ALWAYS`. Il secondo espone la stessa funzione
tramite un upstream che restituisce un valore distinto. Passano l’inoltro
dell’header applicativo, il percorso locale con `enabled: false`, il
divieto del secondo hop e il replay con la stessa chiave senza ripetere
l’inoltro. Il grafo normale e di build della feature isolata coincide
con quello del core. La risposta fresca espone
`X-NanoFaaS-Offloaded` come header HTTP, senza aggiungerlo all’envelope SDK
o all’esito archiviato. La feature resta fuori dalle ricette pubbliche.

Per l’offload ordinario, `nanofaas.offload.enabled` abilita i due percorsi
e `nanofaas.offload.pressure-enabled` regola solo l’inoltro per pressione.
Entrambi valgono `true` per default. `nanofaas.offload.target-url` fornisce
il target di riserva. Un target non vuoto della funzione ha precedenza.
L’anteprima inoltra verso URL HTTP o HTTPS validi. La prova a processo
verifica il target globale, la precedenza della CLI sull’ambiente e
l’effetto dei due interruttori sull’eager.

Sul commit `789a85d`, a parità di target e profilo release, il core pesa
7.587.464 byte. Con la sola anteprima eager pesa 7.683.480 byte, circa
94 KiB in più. La misura riguarda l’eseguibile.

```sh
cargo build --locked --offline --no-default-features \
  --features ordinary-offload-preview -p nanofaas-control-plane
NANOFAAS_TEST_OFFLOAD_BINARY="$PWD/target/debug/nanofaas-control-plane" \
  cargo test --locked --offline --no-default-features \
    -p nanofaas-control-plane --test offload_eager_process -- --ignored
```

La fixture `offload_pressure_process` trattiene una chiamata fisica
nel runtime locale e occupa un unico posto nella coda sincrona. L’anteprima
inoltra entrambi i rifiuti `DEPTH` e `EST_WAIT` a una destinazione esplicita
della funzione. L’hop già ricevuto e la scadenza in coda restano risposte
locali. La prova verifica il replay della chiave, l’header HTTP
`X-NanoFaaS-Offloaded` sulla risposta fresca e uno slot fisico locale
occupato durante l’inoltro. La prova unitaria del percorso LOCAL verifica
che l’input mantenga la stessa rappresentazione finché la coda lo accetta.
Il caso di inoltro serializza l’envelope una sola volta.

Sul commit `66ffeca`, con target e profilo release identici, il binario con
le due code pesa 8.037.464 byte. Con l’anteprima ordinaria abilitata pesa
8.104.920 byte, circa 66 KiB in più. Il confronto include `ALWAYS` e
l’inoltro per pressione. Per riprodurlo, compila il binario qui sotto anche
con `--release`, poi ripeti la build release omettendo
`ordinary-offload-preview`.

```sh
cargo build --locked --offline --no-default-features \
  --features ordinary-offload-preview,async-queue,sync-queue -p nanofaas-control-plane
NANOFAAS_TEST_OFFLOAD_BINARY="$PWD/target/debug/nanofaas-control-plane" \
  cargo test --locked --offline --no-default-features \
    -p nanofaas-control-plane --test offload_pressure_process -- --ignored
```

## Composizione pubblica e compatibilità V1

Il descrittore Java `offload` non richiede altri moduli. Il preset
`java-default` seleziona Kubernetes e offload. Le tre ricette one-shot
nella baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205` selezionano anche
Docker, P2P e forecasting. La composizione deve conservare entrambi i
percorsi e il core deve continuare a escludere l’offload.

La variante locale di `d69e39a` ottenuta togliendo il provider Docker da
`offload-runtime-preview` non compila, sia da sola sia insieme al provider
Kubernetes. `state.rs` e `catalog_coordinator.rs` usano `DockerLifecycle` e
il proprietario delle repliche locali. L’offload ordinario ha già un
percorso separato con il pool HTTP del core. La variante di prova è stata
ripristinata dopo il controllo.

Il server Rust `d69e39a`, avviato su loopback con one-shot attivo,
restituisce `404` per `POST /v1/admin/offload/one-shot/epochs/0/prepare`.
Lo stesso avvio risponde `200` al controllo di stato e `409` alla
preparazione V2 prima della configurazione. L’operazione V1 è presente
nell’OpenAPI Java e il controller delega la preparazione e l’attuazione
alla modalità V1. `LogicalEpochService` accetta al momento solo la
configurazione V2. La compatibilità V1 comprende configurazione,
preparazione manuale e schedulazione, oltre alla parità OpenAPI.

Il frammento Rust in `crates/control-plane/src/openapi/offload-one-shot.json`
deriva dal blob Java `660ef35d8a8540ee1ac73010e122cfffceb3faa7`. La prova del compositore controlla le
dieci operazioni e l’overlay sull’invocazione sincrona. Il frammento è
presente come fixture e attende il collegamento al profilo pubblico.

Il controllo di stato Rust espone inoltre il `localEndpoint` durante
`ISOLATED` e `LEFT` e ripubblica la stessa `incarnation` dopo il rientro.
Il binario `d69e39a` riproduce entrambe le condizioni con tre transizioni
HTTP riuscite. In Java `P2pService.transportSession()` non espone una
sessione fuori da `ACTIVE` e `join()` crea una nuova incarnazione.
Il collegamento pubblico di offload deve usare la sessione pubblicata dal
proprietario P2P anche per gli annunci e per l’identità usata nelle aste.

L’uso diretto di `futures-util` per gli stream dell’asta e di Kubernetes
richiede solo `std`. Su Linux x86-64, dopo la disattivazione delle feature
predefinite della dipendenza diretta, l’anteprima one-shot risolve 132
pacchetti normali e di build, uno in meno (`futures-macro`). Kubernetes
ne risolve ancora 192. Il core e l’offload ordinario restano entrambi a
110. Passano 1.382 test della libreria con l’anteprima one-shot e le
code, 363 casi Kubernetes e le dieci fixture della policy Cargo.

L’anteprima ordinaria accetta `nanofaas.offload.one-shot.enabled=false`
sia da CLI sia da ambiente. La validazione usa il valore effettivo dopo
aver applicato la precedenza CLI. Un valore effettivo `true` richiede un
binario che includa il runtime one-shot. La prova in avvio ordinario con
`false` ha ottenuto `404` sia dallo stato sia dal caricamento profili.

### Prova del preset Java con l’anteprima ordinaria

La build di prova da `1e8e42e` sostituisce `offload` con
`ordinary-offload-preview` nella selezione di `java-default`. Sul target
`x86_64-unknown-linux-gnu` il grafo normale e di build contiene gli stessi
192 pacchetti del preset senza offload. La policy Cargo conferma
l’esclusione dei provider Docker e containerd.

Il binario release misura 19.105.496 byte, con SHA-256
`464f79bbfb533b0f01205e5b70d72297a5a8d782c8f4cc7d671eb42228da08b1`.
La prova Kubernetes su loopback ha completato 20 invocazioni per catalogo
persistente e 20 per catalogo volatile. `VmHWM` sotto carico ha raggiunto
14.588 KiB e 14.288 KiB rispettivamente. Usando lo stesso binario, la
prova di offload eager ha verificato l’inoltro, il replay e il limite di
un hop con one-shot esplicitamente disabilitato.

```sh
features=async-queue,autoscaler,build-metadata,concurrency-control,k8s-deployment-provider,ordinary-offload-preview,runtime-config,sync-queue
cargo build --locked --offline --release -p nanofaas-control-plane \
  --no-default-features --features "$features" --bin nanofaas-control-plane
binary="${CARGO_TARGET_DIR:-target}/release/nanofaas-control-plane"
NANOFAAS_MEASURE_K8S_BINARY="$binary" cargo test --locked --offline \
  -p nanofaas-control-plane --no-default-features --features "$features" \
  --test catalog_restart binary_kubeconfig_runs_managed_function_in_both_catalog_modes -- --nocapture
NANOFAAS_TEST_OFFLOAD_BINARY="$binary" NANOFAAS_TEST_OFFLOAD_KUBECONFIG="$loopback_kubeconfig" \
  cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --test offload_eager_process eager_offload_reaches_the_remote_function_and_never_relays_an_incoming_hop -- --ignored
```

Il secondo comando di test usa un kubeconfig con contesto e namespace
espliciti e un server HTTP su loopback. La prova eager registra funzioni
`LOCAL` ed `EXTERNAL`, quindi non richiede chiamate a quell’API Kubernetes.
La prima prova include invece un’API Kubernetes simulata dal test.

L’OpenAPI del binario con l’anteprima ordinaria descrive
`X-NanoFaaS-Offloaded` per la risposta fresca, inclusi `502 OFFLOAD_FAILED`
e `504 OFFLOAD_TIMEOUT`. Il replay continua a omettere l’header. Le prove
HTTP verificano invocazione inoltrata, errore della destinazione e timeout
su loopback. La prova del compositore verifica che il core non dichiari
l’header e che l’anteprima ordinaria non dichiari le rotte one-shot.

### Prototipo di composizione `offload`

Il commit di prova `427ec0b` nel ramo `codex/offload-feature-decouple-reviewed`
assembla `java-default` con l’offload ordinario e il profilo delle ricette
one-shot con il runtime esistente. La combinazione one-shot usa
`offload`, `container-deployment-provider`, `forecasting` e `p2p-discovery`.
Nella baseline Java, il controllo fisico delle repliche per one-shot è
esposto dal provider container locale. Il provider Kubernetes eredita
i valori predefiniti che negano il controllo fisico e per epoca.

Sul target Linux x86-64, i grafi Cargo normali e di build coincidono con
quelli di riferimento in tutti e tre i confronti: core ordinario (110
pacchetti), Kubernetes (192) e anteprima one-shot (132). `xtask` valida
le tre ricette convertite nel prototipo. I manifest dei due assemblaggi
`dev` riportano le selezioni richieste e gli SHA-256 verificati:

| Profilo | SHA-256 |
| --- | --- |
| `java-default` | `ba1254497066698e14294aeeeebf54e5be724d4f3b7e494fc75e40a9ddd9ab39` |
| One-shot con sync queue | `c77a836782440c2587beb2066b9f559df08ac1bb1fc1db9b1a6f54f3aaa02a8c` |

Le prove su loopback verificano inoltro ordinario nel binario
`java-default` e assenza di stato e upload quando one-shot è disabilitato.
Con one-shot attivo, lo stato restituisce 200 e un upload di profilo
senza header obbligatori restituisce 400. La composizione pubblica resta
soggetta all’accettazione V1 e alla correzione del riuso dell’incarnazione
P2P. Il prototipo conserva l’OpenAPI ordinaria e lascia il frammento
amministrativo one-shot nella fixture.

La suite della composizione combinata prova l’upload sullo stesso store
usato dall’asta. Il test di processo verifica separatamente che il server
monti sia lo stato sia l’upload con one-shot attivo e che risponda 404 a
entrambi quando è disabilitato.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue \
  --lib --test offload_runtime_process
```

```sh
CARGO_NET_OFFLINE=true cargo run --locked --offline -p xtask -- \
  build --preset java-default --profile dev --output artifacts/offload-prototype-java
CARGO_NET_OFFLINE=true cargo run --locked --offline -p xtask -- \
  build --modules offload,container-deployment-provider,forecasting,p2p-discovery,build-metadata,sync-queue \
  --profile dev --output artifacts/offload-prototype-one-shot
```

La verifica architetturale del prototipo ha coperto 2.501 profili Cargo
su Linux x86-64, con dipendenze normali e di build. Il controllo sorgente
ha passato le sue 10 regole e ha riportato 8.599 riferimenti che
l’estrattore non ha risolto, fuori dalla copertura verificata.

### Identità della sessione nelle informazioni P2P e offload

L’owner della membership pubblica l’endpoint dell’applicazione dopo il
bind e a ogni rientro riuscito. L’annuncio P2P e lo stato offload leggono
la stessa pubblicazione. L’isolamento, la partenza e lo shutdown la
svuotano. La preparazione manuale acquisisce l’incarnazione corrente
prima di inviare il comando al proprietario dell’epoca.

La prova di processo verifica lo stato vuoto durante `ISOLATED` e `LEFT`,
il rinnovo dell’incarnazione e la stabilità durante un `ACTIVE` idempotente.
Occupa poi la porta durante `LEFT` e verifica il `409` e lo stato vuoto
prima del rientro riuscito.

Il dispatch sincrono di un’invocazione originale acquisisce l’endpoint
corrente alla selezione e lo ricontrolla alla presa in carico del
tentativo locale o cloud. Il fallback cloud in assenza di piano usa
l’incarnazione corrente. Un piano attivo pubblicato da una vecchia
incarnazione non è più instradabile né esposto come attivo dallo stato.
Finché il vecchio piano resta pubblicato, una nuova invocazione originale
usa la configurazione corrente e il fallback cloud con epoca 0. Il test
verifica sia il nuovo invio sia il rifiuto dei tentativi già selezionati
prima del rientro. La fase di transizione porta lo stesso identificativo
della sessione. Una transizione della sessione corrente continua a
riservare il passaggio al nuovo piano. Dopo il rientro, se è ancora
pubblicata la vecchia transizione, una nuova invocazione originale può
usare il fallback cloud.

Il trasporto dello scheduler legge l’endpoint corrente per le proposte
e rifiuta i pacchetti quando la sessione locale non è disponibile.
I retry dell’inoltro e le risposte STATUS in volo verificano
l’incarnazione da cui è partita la richiesta. L’asta manuale o
schedulata conserva nello stesso controllo l’incarnazione locale e
il roster usati all’ammissione. L’attivazione ricontrolla entrambi
prima di chiedere nuove repliche. Le fixture coprono il rifiuto
del pacchetto durante l’isolamento, la perdita dell’endpoint durante
l’asta e il cambio di incarnazione fra negoziazione e attivazione.
Il collaudo con l’inoltro HTTP fra due nodi resta aperto.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload-runtime-preview --test offload_runtime_process
```

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload-runtime-preview --lib offload_cloud_dispatch
```

### Contratto temporale V1 da verificare

Il riferimento Java è il commit `283e01a`. Per la modalità schedulata
`OneShotOperations.nextWindow` sceglie una finestra futura sulla griglia.
Il percorso manuale accetta i due estremi della richiesta e li passa
alla preparazione. Il confronto con la griglia è esplicito solo nel
percorso V2. In V1 `EpochCoordinator.begin` richiede che
l’orologio UTC sia strettamente precedente a `startsAt`, ricontrolla
l’anticipo dopo aver acquisito gli input e limita l’asta al minore tra
il budget configurato e il tempo residuo fino a `startsAt`. Un
orologio che raggiunge `startsAt` durante l’acquisizione produce
`DEADLINE`. Soltanto il piano è utilizzabile nella finestra
`[startsAt, endsAt)`.

Per l’accettazione V1 servono casi locali con preparazione prima
dell’inizio, allo scoccare dell’inizio e dopo. Va anche verificato il
budget abbreviato quando l’anticipo è minore del budget dell’asta.
Il rifiuto delle finestre oltre l’orizzonte e il limite di un giorno
sulla durata si verificano separatamente.

Il costruttore Rust V1 usa gli estremi già congelati con il forecast e
calcola la scadenza monotona prima di avviare il coordinatore.
Il test con orologio fermo prova un anticipo maggiore del lead, un
budget ridotto a 10 ns e il rifiuto all’inizio esatto. Una prova
separata usa una finestra manuale fuori griglia e verifica che gli
estremi attraversino il coordinatore. V2 continua a richiedere
la griglia. Il collegamento HTTP e lo scheduler V1 devono ancora
fornire al costruttore l’osservazione UTC e la verifica di
validità durante l’asta.

### Handoff V1 e confini della finestra

V1 e V2 usano lo stesso proprietario dei piani e delle repliche.
Per V1 il limite dell’asta resta ancorato all’avvio monotono.
La finestra della preparazione fisica si calcola usando un campione
monotono associato allo stesso campione UTC dopo il congelamento
degli input. In questo modo il tempo speso a congelare gli input
non anticipa la finestra riservata.

Il lifecycle conserva il piano preparato fino al passaggio ad active
e rifiuta una finestra in conflitto con il piano o con le assegnazioni
già riservate. Dopo una preparazione V1, il fencing del protocollo
resta valido anche dopo il drain. La pubblicazione V1 offre una sola
verifica di UTC sana e appartenenza a `[startsAt, endsAt)` a lookup,
stato e presa in carico del dispatch.

La fixture locale usa il catalogo Rust e un daemon Docker simulato.
Completa negoziazione, preparazione e rilascio, e verifica i rifiuti
prima della finestra, allo scadere, con clock non valido, con una
finestra sovrapposta e dopo un tentativo di passaggio a V2. Il
proprietario arma il timer dopo la finalizzazione del piano. L’API
amministrativa e il proprietario leggono lo stesso campione di clock.
Se il clock è indisponibile all’apertura, il timer riprova entro la
finestra; il dispatch verifica a sua volta la validità UTC. La rimozione
di un piano precedente rimane recuperabile dalla preparazione
successiva o dal drain. L’API manuale collega lo scambio READY V1 al
piano preparato. Lo scheduler V1 usa la stessa preparazione con una
finestra scelta sulla griglia e una qualificazione dei tempi.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue \
  --lib docker_one_shot_v1_handoff
```

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue \
  --lib offload_configured_epoch
```

### Separazione dei topic P2P

Il responder selezionato registra i topic di asta e di readiness per
entrambi i protocolli. L’inbox conserva il topic ricevuto. L’asta e il
replay confrontano il topic con il protocollo dell’epoca prima di
accettare un pacchetto. READY e ACK V1 usano lo stesso scambio di V2
con l’origine monotona del proprio epoch.

La fixture P2P locale verifica che entrambi i topic V1 passino dalla
membership selezionata e conservino la loro identità. Il test dell’asta
V1 verifica anche lo scarto di pacchetti consegnati sui topic V2 o di
readiness. Le prove esercitano i servizi P2P in-process.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue \
  --lib offload_
```

### Accettazione dell’API manuale e dello scheduler V1

Il percorso manuale usa `POST /v1/admin/offload/one-shot/epochs/{epoch}/prepare`
con `startsAt` e `endsAt`. Non richiede una sessione né una seconda
richiesta di attivazione. La risposta di una preparazione riuscita
ha il formato `PlanActivation`, con piano, repliche desiderate e
pronte, data di preparazione e diagnostica. `FAILED` nel coordinatore
resta una risposta `PlanActivation`, anche per clock indisponibile o
finestra già iniziata. Un corpo non decodificabile produce HTTP 400.
Una configurazione mancante o un conflitto di modalità produce HTTP
409. La fixture HTTP
deve usare un inizio fuori griglia, mantenendo la durata del periodo
configurato richiesta da `ProfileEpochInputFactory`, e verificare che
la risposta preceda l’apertura del dispatch. Il test di processo deve esercitare
il percorso quando il profilo one-shot è abilitato.

La configurazione schedulata V1 seleziona l’indice di griglia che
contiene `UTC + leadTime` e lo usa solo se il suo inizio è ancora
futuro. Se `UTC + leadTime` precede l’anchor, oppure l’inizio è già
arrivato, il tick non si assegna una finestra. Per il passaggio da
manuale a schedulato si usa la prima finestra futura come ripiego
quando il tick ordinario non ha un candidato, allo scopo di
verificare il limite imposto dall’ultimo epoch manuale. Un tick
ripetuto non può preparare di nuovo un epoch già reclamato.

Sono necessari almeno 20 campioni operativi `PREPARED` coerenti con
la configurazione e la topologia corrente. Java conserva al più gli
ultimi 128. Il doppio del p99 a rango intero superiore deve essere
strettamente inferiore sia al lead sia alla frazione operativa del
periodo. Le fixture devono coprire cambio di topologia o profilo,
19 e 20 campioni, uguaglianza al limite, primo tick prima dell’anchor
e passaggio a un epoch successivo senza ripetizioni. Questi controlli
V1 restano nel proprietario del lifecycle e nei suoi input congelati.
V2 mantiene il proprio avvio di sessione e l’attivazione esplicita.

### Verifica della composizione pubblica e prova Docker V1

Il merge `64413ea` passa 1.378 test di libreria e un test di
processo con i moduli pubblici. Undici casi risultano ignorati.
Il controllo sorgente passa 10 regole e lascia 8.722 riferimenti
fuori dalla risoluzione. `cargo check` e `cargo tree --edges
normal,build` su core e su `offload` da solo confermano che entrambi
compilano e che i loro grafi sono privi di `kube`, `k8s-openapi` e
`jiff`.

La release `11f7ac5`, compilata con `xtask` e i sei moduli pubblici
indicati nella procedura precedente, pesa 15.420.296 byte. Il suo
SHA-256 è `654c3b8f6369cec8c3da5ef4b79760bab52f5e9a5a08d65517c6b4f93ee98b50`.
L’archivio Docker pesa 18.718.208 byte. La prova `mesh-forward` con
Docker rootless locale e l’immagine SDK originale verifica
l’assegnazione READY tra due nodi, l’output `42` sul venditore e zero
traffico locale o cloud sull’acquirente. Entrambi i control plane
si arrestano con codice 0 e le repliche gestite vengono rimosse.

Per la nuova prova `legacy` si usano la stessa immagine SDK e la
stessa composizione pubblica. Il probe richiede un `PREPARED` prima
dell’inizio di una finestra fuori griglia, verifica l’apertura del
piano dentro la finestra e invoca il workload. La release di partenza
`11f7ac5` fallisce con 400 alla configurazione V1. La prova dovrà
passare dopo il collegamento dell’API manuale.

```sh
TMPDIR="$test_scratch" sh scripts/test-offload-preview-native.sh \
  "$test_docker_socket" "$control_plane_package" "$one_shot_workload_archive" legacy
```

La release `0caf9a2` ha superato la prova `legacy` su un nodo con
Docker rootless. Una durata diversa dal periodo ha dato HTTP 400.
Una finestra con inizio fuori griglia e durata esatta ha prodotto
`PREPARED` prima di `startsAt`. Il piano è diventato attivo dentro
la finestra, il workload SDK originale ha restituito `42` e il
replay idempotente ha mantenuto lo stesso ID di esecuzione. Il
control plane è uscito con codice 0 e ha rimosso le proprie repliche.
La stessa release ha passato `mesh-forward` V2.

La prova `legacy-mesh-forward` su `0caf9a2` ha isolato una regressione
Rust. L’acquirente aveva ricevuto READY per due unità, ma il venditore
aveva finito la preparazione e ha rifiutato il successivo READY_ACK.
L’acquirente ha registrato `PEER_REFUSED` e un residuo cloud di 2
richieste al secondo. La prova verifica che l’ACK arrivi ancora al piano
V1 preparato prima dell’inizio della finestra, che restino zero unità
locali o cloud e che l’esecuzione terminale risulti sul venditore.

La release `9c350ee` ha superato `legacy-mesh-forward`, `legacy` e
`mesh-forward` con l’immagine SDK originale e Docker rootless locale.
In V1 entrambi i peer sono arrivati a `PREPARED`. L’acquirente ha
confermato l’assegnazione READY e ha inoltrato al venditore, che ha
registrato l’esecuzione terminale con output `42`. Tutte e tre le prove
confermano l’uscita con codice 0 e la rimozione delle repliche gestite.

Il binario pesa 15.554.456 byte e l’archivio Docker 18.851.328 byte.
SHA-256 del binario
`518b2b40d5992342eaf11c8417933032c9904bd2eee6184f3aaa6a48e4c82117`.
La suite pubblica ha passato 1.378 test di libreria e un test di
processo, con 11 ignorati. Il primo giro, eseguito insieme a Docker,
aveva osservato una richiesta in più nel test Kubernetes
`managed_patch_precommit_failure_does_not_touch_provider`. Il test
isolato e la suite completa a Docker fermo sono passati. La scansione
sorgente ha passato le sue 10 regole e lascia 8.745 riferimenti fuori
dalla sua risoluzione.

### Scheduler V1 nella composizione pubblica

La [ricetta Docker one-shot](../../recipes/docker-one-shot.yaml) usa i cinque
moduli di `cli-offload`. La [prova Linux](https://github.com/Nanofaas/nanofaas-control-plane-rust/actions/runs/50598778877/job/156128784133)
ha restituito `3141142004419441389` con e senza `sync-queue` per gli epoch
manuali e schedulati e per l’inoltro tra due nodi. La CI aggiunge la coda
solo nella seconda variante.

La release `56a8196` usava sei moduli, compresa `sync-queue`. Docker rootless
locale ha verificato che dopo 19 preparazioni complete il passaggio a
schedulato restituisca HTTP 400. Dopo il ventesimo campione viene
accettata la configurazione, il percorso manuale restituisce HTTP 409 e
il proprietario prepara una sola volta l’epoca 20. Il workload SDK
originale restituisce `42`. La stessa release passa l’inoltro tra due
nodi sia in V1 sia in V2. Ogni prova elimina tutti i container gestiti e
i control plane terminano con codice 0.

Il binario pesa 15.595.784 byte e l’archivio Docker 18.892.288 byte.
SHA-256 del binario
`0142e0476a13548c283afc9047d8c02bb92d808357e7b2dd8a61e0ac90b842ab`.
La suite pubblica ha passato 1.381 test di libreria e un test di
processo, con 11 ignorati. I test offload mirati, ripetuti dopo la
revisione di griglia e p99, sono 80. La scansione sorgente passa 10
regole e lascia 8.768 riferimenti fuori dalla sua risoluzione.

Il confronto indipendente con DeepSeek ha confermato il calcolo del
rango intero e la finestra strettamente futura. Il codice usa la
conversione delle etichette già disponibile. La prova della frazione
operativa isola l’uguaglianza a quel limite anche con anticipo sufficiente.

```sh
cargo run --locked --offline -p xtask -- build --verify --profile release \
  --modules build-metadata,container-deployment-provider,forecasting,offload,p2p-discovery,sync-queue --output "$artifact_directory"
TMPDIR="$test_scratch" sh scripts/test-offload-preview-native.sh \
  "$test_docker_socket" "$control_plane_package" "$one_shot_workload_archive" legacy-scheduled
```
