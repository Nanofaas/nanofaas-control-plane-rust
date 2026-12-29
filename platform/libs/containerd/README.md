# nanofaas-containerd

Operazioni native di containerd sul socket Unix. Questo crate è usato dal provider containerd della
[ricetta Linux](../../recipes/containerd.yaml). Le prove del primo probe
riportano i relativi checkpoint. Lo
[stato della composizione pubblica](../../docs/ROADMAP.md#composizione-pubblica-e-lavoro-residuo)
riepiloga il provider attuale.

Il test usa `containerd-client` 0.9.0 su Linux x86_64 GNU con Rust 1.100.1.
Un server HTTP/2 locale simula il protocollo gRPC di `Version`, `Containers/List`
e `Tasks/Get` su un socket Unix. Il test verifica il namespace su ogni
richiesta e correla l'ID del container con il task richiesto. `NotFound`
indica un task assente. `Unavailable` interrompe la lettura dell'inventario.
Il server in prova rappresenta tre namespace. Non serve un daemon.

Il binario diagnostico `containerd-probe` (manifest `tools/containerd-probe/Cargo.toml`) accetta anche `probe SOCKET NAMESPACE --json`.
La risposta riporta la versione del daemon e i container con ID, stato
in esecuzione e PID del task. Il PID è `null` quando il daemon indica
che il task è assente. La forma testuale dei due argomenti resta
compatibile. Nel test nativo, la lettura gRPC indipendente conferma il PID
del task SDK dopo il riavvio del daemon. Dopo `Tasks/Delete` riporta il
container senza task e dopo la rimozione dei metadati restituisce un
inventario vuoto.
[Client upstream](https://docs.rs/containerd-client/latest/containerd_client/)

La prova ha un workspace e un lockfile propri. Serve `protoc` durante la
compilazione. La verifica ha usato Protobuf 33.1 dal pacchetto Linux x86_64
`com.google.protobuf:protoc:4.33.1` con SHA-256
`20f95fb179a32e5a721cc2b647a3cb43cd56b748dd1dd01b8cfbf88b4dd08a7a`.
[Requisito di build upstream](https://github.com/containerd/rust-extensions/blob/main/README.md)

```sh
export PROTOC=/percorso/assoluto/protoc
cargo test --locked --offline --manifest-path platform/libs/containerd/Cargo.toml
cargo clippy --locked --offline --manifest-path platform/libs/containerd/Cargo.toml \
  --all-targets -- -D warnings
cargo build --locked --offline --manifest-path platform/libs/containerd/Cargo.toml \
  --release --config 'profile.release.strip="symbols"'
```

L'eseguibile di prova occupa 2.035.240 byte (1,94 MiB) con i simboli rimossi.
Il valore misura il solo eseguibile di lettura, che include Tokio e il
trasporto gRPC. Il costo del provider completo resta da misurare.

| Dipendenze esterne risolte | Core | Prova | In comune | Solo nella prova |
| --- | ---: | ---: | ---: | ---: |
| `normal` | 100 | 59 | 38 | 21 |
| `normal,build` | 108 | 81 | 41 | 40 |

I conteggi usano coppie distinte di nome e versione per gli alberi `cargo tree`
risolti separatamente sul toolchain fissato. Le dipendenze `dev` sono escluse.
La differenza include eventuali versioni risolte diversamente e non misura il
numero di pacchetti che verrebbe aggiunto dopo l'unione dei grafi.

```sh
cargo tree --locked --offline --no-default-features -p nanofaas-control-plane \
  --prefix none --format '{p}' -e normal,build
cargo tree --locked --offline --manifest-path platform/libs/containerd/Cargo.toml \
  --prefix none --format '{p}' -e normal,build
```

Il prossimo incremento del provider deve verificare l'identità salvata
prima di interrogare o rimuovere risorse. La libreria del probe ora legge
il riferimento allo snapshot padre dalla configurazione dell’immagine già
scompattata. La prova distingue un padre vuoto previsto da un riferimento
mancante. `Snapshots/Prepare` usa `overlayfs` e restituisce i mount da passare
a `Tasks/Create`. La preparazione riceve una lease containerd attiva dal
chiamante. [Riferimenti di garbage collection](https://github.com/containerd/containerd/blob/main/docs/garbage-collection.md)

Prima di `Snapshots/Remove`, la libreria richiede che `Stat` confermi nome,
padre, tipo attivo e il token dell’operazione. Le fixture sul socket Unix
coprono un `AlreadyExists` con proprietario diverso. Il chiamante del
futuro lifecycle dovrà conservare la stessa identità e gestire la lease
fino alla creazione dei metadati del container. L’integrazione con il
lifecycle del provider e la rete CNI restano aperte.
[Piano del provider](../../docs/superpowers/plans/2026-12-04-local-container-providers.md#rootless-containerd-acceptance)

La libreria espone anche `pull_overlayfs`. Delega al daemon il pull dal
registro e lo scompattamento per la piattaforma Linux richiesta. Una fixture
decodifica la richiesta sul socket Unix e verifica i nomi protobuf, il
namespace, la scadenza, la piattaforma e l’opzione `registry_hosts`. Il
percorso opzionale è interpretato dal daemon. L’errore restituisce il codice
gRPC ed esclude il messaggio del registro.

## Prova locale con un daemon

La prova usa containerd 2.2.2 dal tarball Linux upstream, verificato con il
checksum pubblicato. Richiede Linux con namespace utente e `overlayfs`
unprivileged, `unshare`, `mount`, `ip` e Python 3. Dopo aver predisposto la
cache Cargo e `PROTOC`, esegui il comando dalla radice del repository.
[Release containerd 2.2.2](https://github.com/containerd/containerd/releases/tag/v2.2.2)

```sh
sh platform/libs/containerd/tests/native-overlayfs.sh /percorso/assoluto/containerd
```

Lo script avvia il daemon e un registry HTTP con una sola immagine sintetica
in namespace Linux privati. Usa un filesystem temporaneo e copre `/run`
solo nel namespace della prova per isolare la directory dei socket shim.
Il test verifica pull, chain ID atteso, mount dello snapshot, associazione
alla lease, rifiuto della rimozione con token diverso e rimozione idempotente.
Il riferimento usa `registry.invalid`, raggiungibile solo grazie al
`hosts.toml` indicato nella richiesta.
Il registry espone un manifest diretto e un indice multiarch con una
piattaforma estranea in prima posizione. I manifest omettono `mediaType`
nel JSON. `load_image` usa il tipo del descrittore e verifica il digest
della configurazione scelta, i valori di processo e il padre dello snapshot.
[Difetto Java #336](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/336)

Il lettore gRPC riceve dal chiamante il limite di byte e applica una sola
scadenza a ogni stream. Le fixture su socket verificano offset contigui,
lettura troncata e dati oltre la dimensione dichiarata. Il resolver attuale
gestisce manifest diretti e indici a un livello con piattaforme dichiarate.
La prova reale usa un solo layer. CNI, accesso a registry autenticati e
ripristino dopo riavvio restano da verificare.

## Prova locale del task con crun

Lo stesso script può avviare un task OCI tramite `containerd-shim-runc-v2`.
Metti lo shim della stessa release del daemon nel `PATH` e fornisci un
BusyBox statico per l’architettura locale. Per la prova senza cgroup delegati
usa il wrapper eseguibile del repository e indica il percorso di `crun`.

```sh
NANOFAAS_NATIVE_CRUN="$PWD/platform/libs/containerd/tests/crun-no-cgroup.sh" \
  NANOFAAS_NATIVE_CRUN_BINARY=/percorso/crun \
  NANOFAAS_NATIVE_BUSYBOX=/percorso/busybox-static \
  sh platform/libs/containerd/tests/native-overlayfs.sh /percorso/containerd
```

La prova crea metadati container e snapshot, rilascia la lease dopo aver
confermato i metadati, avvia `Entrypoint` e `Cmd` dell’immagine e attende
il codice 42. Il processo restituisce 42 solo con ambiente e directory di
lavoro attesi. La prova rimuove il task terminato, i metadati e lo snapshot.
Verificata su Linux x86_64 con containerd e shim 2.2.2 e crun 1.8.1. Usa
namespace utente, mount e rete privati. Il test copre l’avvio e la pulizia
nominali, con la configurazione OCI costruita nel fixture.

Imposta `NANOFAAS_NATIVE_STOP=term` per verificare l’uscita gestita dal
processo o `NANOFAAS_NATIVE_STOP=kill` per verificare l’escalation dopo la
scadenza. Il wrapper senza cgroup inoltra il segnale all’init del task.
Il test gRPC separato verifica la richiesta `all=true` inviata dal client.

Aggiungi `NANOFAAS_NATIVE_CNI=/percorso/plugin-cni` con `bridge`,
`host-local`, `firewall` e `loopback` e rendi `iptables` disponibile nel
`PATH` per eseguire anche la variante con CNI. La fixture assegna al task
`10.90.10.2/24`, lo avvia nel namespace CNI e richiede una chiamata HTTP al
gateway prima di tornare 42. Dopo la terminazione esegue `DEL` in ordine
inverso e verifica il rilascio del lease IPAM. La prova è stata eseguita
con i plugin Debian 1.1.1 e `iptables` 1.8.9. Per ora il fixture esegue
direttamente i plugin. La gestione CNI e il recupero del provider restano
da integrare in Rust.

Aggiungi `NANOFAAS_NATIVE_CNI_INGRESS=1` per verificare anche la direzione
dal namespace chiamante al task. Il test raggiunge l’IP CNI su porta 8080,
verifica HTTP 200 e il corpo dell’endpoint sintetico. Il task conclude
solo dopo aver servito quella richiesta. Il traffico inverso continua a
essere verificato con la richiesta al gateway. Il client apre una nuova
connessione, verifica i metadati con il token di proprietà, rifiuta un
token estraneo e conferma lo stesso PID in stato Running prima dell’HTTP.

### Riavvio del daemon con cgroup delegato

Con systemd utente, cgroup v2 e gli stessi plugin CNI, seleziona il
binario crun reale. Lo script crea uno scope utente temporaneo e rende
visibile a crun soltanto il sottalbero di quello scope.

```sh
NANOFAAS_NATIVE_CRUN=/percorso/crun \
NANOFAAS_NATIVE_BUSYBOX=/percorso/busybox \
NANOFAAS_NATIVE_CNI=/percorso/plugin-cni \
sh platform/libs/containerd/tests/native-delegated.sh /percorso/containerd
```

La prova autentica prima il PID con `Tasks/ListPids`, termina il solo
daemon della fixture, lo riavvia sullo stesso stato e verifica proprietà,
PID invariato, HTTP e pulizia. Prima del riavvio controlla anche che crun
abbia applicato peso e quota CPU, riserva e limite di memoria nel cgroup
effettivo del task. Riprodotta in locale con containerd 2.2.2 e crun 1.8.1
sulla stessa rete CNI sintetica della prova precedente. Il probe riceve
valori interi già normalizzati. La conversione dalle risorse della funzione
sarà eseguita nel provider.

Con il wrapper senza cgroup, `Tasks/ListPids` fallisce prima del riavvio
con «the container is not using cgroups». Dopo il riavvio i metadati
restano leggibili e `Tasks/Get` restituisce NotFound perché il daemon
esclude lo shim dal proprio inventario. Il lifecycle deve distinguere
questa assenza dalla terminazione verificata della replica.

Imposta anche `NANOFAAS_NATIVE_SUBUIDS=1` per verificare l’avvio come
utente nominato non root. Questa modalità usa le mappe subordinate già
assegnate all’utente Linux. Il fixture legge `/etc/passwd` e `/etc/group`
dallo snapshot sintetico e il task verifica UID 1000, GID 1001 e gruppo
supplementare 1002. Il resolver rifiuta nomi sconosciuti. Il branch di
revisione del control plane collega il mount allo snapshot preparato per
il task. Il lettore usa
`openat2` per confinare la risoluzione dei link e legge solo file regolari
entro il limite fornito dal chiamante.
[Issue Java #337](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/337)

## Verifica della disponibilità del daemon

Il probe esegue la connessione Unix e la RPC Version entro una sola
scadenza locale. Il test su socket verifica il namespace nell’header e
la scadenza quando Version resta in attesa. La fixture con cgroup
delegati usa lo stesso controllo prima dell’avvio e dopo il riavvio
del daemon, confrontando la versione restituita.

## Avvio dal control plane nel branch di revisione

La fixture del control plane fornisce la configurazione CNI e una
directory privata. Con `containerd-backend`, Rust crea il namespace,
esegue ADD e avvia il task dal percorso restituito. L’uscita 42 conferma
la chiamata del task al gateway del registry. Dopo l’arresto il test
libera il collegamento usando la configurazione salvata e rimuove
metadati, snapshot e lease. Verifica anche che la pulizia lasci attiva
l’allocazione di un secondo tentativo.

Dopo `Snapshots/Prepare` la sequenza monta lo stesso snapshot overlayfs
destinato al task, risolve le credenziali dell’immagine da quel rootfs e lo
smonta esplicitamente prima di comporre la specifica OCI. Il mount accetta
solo la forma a singolo mount overlayfs; gli errori di mount, risoluzione e
smontaggio riportano l’esito esplicito della pulizia. Il test locale verifica
l’uscita attesa, il conflitto con un token estraneo e la pulizia esplicita.
Con le mappe subordinate, il task verifica anche UID 1000, GID 1001
e gruppo supplementare 1002. Un secondo tentativo con account
inesistente verifica lo smontaggio e l'assenza di metadati o task nuovi.
La feature resta separata dalla composizione del provider.

Per ripetere la prova, usa gli stessi binari e plugin della variante CNI
e imposta `NANOFAAS_NATIVE_CONTROL_PLANE=1` quando avvii
`tests/native-overlayfs.sh`. La fixture esporta
`NANOFAAS_NATIVE_CNI_CONFIG` e `NANOFAAS_NATIVE_CNI_STATE`.
Aggiungi `NANOFAAS_NATIVE_SUBUIDS=1` se la
macchina ha mappe subordinate per l'utente. Le modalità ingress e stop
hanno prove separate. Il profilo richiede `protoc` per il
client gRPC e lascia invariati i grafi di core, Docker e Kubernetes.

Usa `NANOFAAS_NATIVE_CONTROL_PLANE=1` anche con
`tests/native-delegated.sh` per provare l’arresto di un task in
esecuzione con cgroup v2 delegati. In questa modalità il test controlla
il PID prima dell’arresto e verifica l’assenza del task prima di rimuovere
metadati, snapshot e lease.

## Prova locale della catena CNI in Rust

Con i plugin `bridge`, `host-local`, `firewall` e `loopback` disponibili
nella directory indicata e `iptables` nel `PATH`, il comando avvia il test
del control plane in un namespace Linux privato. Verifica l’IP ottenuto
e il rilascio del lease `host-local`. Il lock di `iptables` risiede nella
directory temporanea della fixture.

```sh
sh platform/libs/containerd/tests/native-cni.sh /percorso/plugin-cni
```
