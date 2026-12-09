# Candidati a librerie e sottomoduli

Analisi del control plane e delle dipendenze del workspace, a partire da `6ffac28`
e aggiornata dopo la centralizzazione di Holt in `forecasting`. La
priorità combina utilità per un altro consumatore, chiarezza della proprietà
dello stato, superficie da mantenere e costo sulle build edge.

| Priorità | Candidato | Perimetro e condizione |
| --- | --- | --- |
| 1 | Compatibilità wire ScaleCube | Framing limitato e codec tipizzati per sync/syncAck, gossip, metadata opachi e failure detector. È il primo candidato a crate interno al workspace, con una prova di interoperabilità Java come consumatore indipendente. |
| 2 | Solver di allocazione delle repliche | Calcolo LSP/LSPr, tipi di input e output, limiti di lavoro e memoria, clock monotono passato dal chiamante. Il solver alloca soltanto lo stato del calcolo. L’asta, la quantizzazione dei flussi, la scelta dei peer e l’attuazione restano nel control plane. Valutare l’estrazione quando serve un simulatore o uno strumento di analisi. |
| 3 | Supporto Linux containerd | [`nanofaas-containerd-transport-probe`](../../tools/containerd-transport-probe/Cargo.toml) è già un crate usato in produzione dal provider. Può diventare un componente con un nome e una sede coerenti con il suo ruolo. Il [runner CNI](../../crates/control-plane/src/containerd_cni.rs) è un confine successivo per un secondo consumatore Linux. Il control plane possiede ancora identità, compensazione, catalogo e recupero. |

## Primo confine ScaleCube

Il target è il sottoinsieme di ScaleCube **2.7.12** esercitato da NanoFaaS.
I tipi in [`p2p_membership_sync`](../../crates/control-plane/src/p2p_membership_sync.rs),
[`p2p_membership_gossip`](../../crates/control-plane/src/p2p_membership_gossip.rs),
[`p2p_metadata_wire`](../../crates/control-plane/src/p2p_metadata_wire.rs) e
[`p2p_failure_detector_wire`](../../crates/control-plane/src/p2p_failure_detector_wire.rs)
dipendono dal limite di [`p2p_frame`](../../crates/control-plane/src/p2p_frame.rs)
e dalle primitive di [`p2p_java_wire`](../../crates/control-plane/src/p2p_java_wire.rs).
Spostare questi elementi insieme. Mantenere privata la decodifica Java a basso
livello e mantenere il rifiuto delle classi estranee ai messaggi tipizzati.

La busta applicativa usa le stesse primitive, ma fissa qualificatori e header
NanoFaaS. L’estrazione deve riusare i primitivi tramite un confine ristretto per
header e payload, lasciando al control plane il mapping di `p2p.req`, `p2p.res`
e `p2p.msg`. Le prove devono verificare sia le buste Java esistenti sia il rifiuto
di classi, dimensioni e header fuori contratto. Nessun decoder Java generico.

Il [servizio di membership](../../crates/control-plane/src/p2p_membership_service.rs)
possiede anche richieste e risposte applicative, limiti d’invio, partecipazione
e pubblicazione dell’endpoint. Il [runtime](../../crates/control-plane/src/p2p_membership_runtime.rs)
collega `AppState`, API amministrativa, persistenza, raccolta informazioni e
selezione dei peer. Lasciarli nel control plane insieme a `send`, `broadcast`,
inventario dei nodi e offload. Valutare trasporto TCP e membership come fasi
distinte se una seconda applicazione deve entrare in un cluster misto e può
fornire configurazione e ciclo di vita propri.

### Prove per un’eventuale estrazione

- Eseguire i test del crate anche come pacchetto autonomo. Le fixture oggi
  puntano fuori dal sorgente con `include_str!`; il pacchetto dovrà avere
  accesso alle catture Java versionate senza una copia del control plane.
- Conservare i confronti byte per byte, i limiti e le prove Java–Rust di join
  e departure. Lasciare nel control plane le regressioni di `request`, `send`,
  `broadcast` e shutdown. [Fixture e prove miste](../testing/java-test-port/p2p-wire-transport.md).
- Aggiornare la [politica delle dipendenze](../../tools/architecture-dependencies.json)
  e le regole sorgente interessate, con una fixture per la dipendenza inversa.
  Il nuovo crate deve restare fuori dal grafo core. Eseguire la CI, confrontare
  le build release core e P2P, e controllare dimensione e RSS con lo stesso
  scenario prima e dopo.
- Prima di una pubblicazione esterna verificare provenienza, licenze e avvisi
  del codice portato e delle fixture. Stabilire API e versione del pacchetto
  quando c’è un consumatore indipendente.

## Confini da mantenere interni

- [`forecasting`](../../crates/control-plane/src/forecasting.rs) coordina le
  finestre di osservazione, la scelta della sorgente e le interrogazioni.
  [`forecast_model`](../../crates/control-plane/src/forecast_model.rs), Oracle
  e Wasm servono la stessa funzionalità di previsione. I pesi e la formula
  di aggiornamento vivono in [`forecasting::holt`](../../crates/control-plane/src/forecasting_holt.rs).
  SOJOURN chiama la stessa formula con pesi e stato propri. Il modulo
  `concurrency-control` dichiara una dipendenza forte da `forecasting`.
- Il [solver](../../crates/control-plane/src/offload_solver.rs) importa ancora
  `java_is_blank` per la validazione degli identificatori. Una futura
  estrazione deve preservare quella validazione e le fixture congelate senza
  una dipendenza verso il control plane.
- Il [pool HTTP](../../crates/control-plane/src/http_pool.rs) ha un motore
  potenzialmente riusabile. Riferimenti delle funzioni, metriche, manutenzione
  e rilascio delle connessioni sono già collegati a più lifecycle del control
  plane. Tenerlo interno fino a un secondo chiamante con esigenze comparabili.
- Catalogo, scheduler, lifecycle dei provider e API amministrative sono
  proprietari di stato NanoFaaS. La suddivisione in moduli già documentata
  consente di lavorare sui confini senza pubblicare API ulteriori. Il provider
  Kubernetes resta un adattatore sopra `kube`.

## Sottomoduli del control plane

Questi scorpori possono essere normali moduli Rust nel crate attuale. Le feature
di composizione servono quando esiste una configurazione utile in cui l'intera
funzionalità è assente. I primi tre candidati fanno parte di contratti già usati
dal core.

| Priorità | Candidato | Confine e prove |
| --- | --- | --- |
| 1 | Validazione dell’input di invocazione | In [`invocation.rs`](../../crates/control-plane/src/invocation.rs#L110) separare il binding del payload e il conteggio di profondità, larghezza, nodi e byte. Il chiamante passa input e limiti. L'API conserva l'ordine tra prelievo del corpo, rate limit, idempotenza e dispatch; i permessi e il lifetime del payload restano agli owner attuali. Conservare `invocation::validate_input`, le [prove sul conteggio dei token](../../crates/control-plane/tests/input_shape_review.rs) e le [regressioni sul rilascio dei riferimenti](../../crates/control-plane/tests/input_reference_capacity.rs). |
| 2 | Formato persistente del catalogo | In [`catalog.rs`](../../crates/control-plane/src/catalog.rs#L473) separare il codec dello snapshot, con versione, default Java, validazione e ordinamento. Lo storage conserva la lettura limitata e la sostituzione atomica; il coordinatore conserva le operazioni sui provider, la serializzazione delle mutazioni e la pubblicazione del registro. Verificare anche la precedenza degli errori, il limite di record e il riavvio con [le fixture del catalogo](../../crates/control-plane/tests/catalog_restart.rs). |
| 3 | Riutilizzo dei corpi di risposta | In [`state.rs`](../../crates/control-plane/src/state.rs#L119) isolare chiave, mappa debole con cap, buffer a dimensione esatta e operazione sincrona di recupero o codifica. `AppState` conserva una sola istanza, l’API seleziona la vista HTTP, `Bytes` tiene vivo il buffer fino alla consegna e i permessi restano ai proprietari attuali. Conservare la serializzazione singola per chiave, la distinzione tra esito di invocazione e stato terminale e le prove di [`delivery_sharing`](../../crates/control-plane/tests/delivery_sharing.rs). |
| 4 | Binding di configurazione all’avvio | In [`startup_input.rs`](../../crates/control-plane/src/startup_input.rs#L1164) separare i parser e l’applicazione delle opzioni di un modulo già coeso, iniziando da containerd o forecasting. Lasciare un unico punto di precedenza CLI/ambiente, un unico inventario delle proprietà riconosciute e una sola finalizzazione di `Config`. Procedere quando si interviene su uno di questi moduli. |

Il [motore dello scheduler](../../crates/control-plane/src/scheduler_engine.rs)
ha già separato indici, store e worker. Usa concretamente `CapacityRegistry`,
`DispatchLease` e timer NanoFaaS. Tenerlo interno: un confine pubblico qui
coinvolgerebbe il contratto di lease, l’ordine dei lock e il cambio di scheduler
a caldo. Nel [pool HTTP](../../crates/control-plane/src/http_pool.rs#L42) il
parsing delle destinazioni è separabile dal pool, con beneficio minore. FIFO,
lease e manutenzione condividono lo stesso stato e restano insieme.

Le regole sorgente includono oggi i file piatti del control plane. Uno
scorporo può seguire i file fratelli esistenti, come `forecasting_holt.rs`, o
estendere prima i selettori e le fixture per riconoscere una nuova gerarchia.
[Perimetro delle regole sorgente](source-rules.md).

## Altri candidati al riuso fuori dal control plane

- Il [client della CLI](../../crates/cli/src/client.rs) è un candidato per un
  secondo tool Rust che debba gestire funzioni, esecuzioni o repliche. Oggi
  dipende da `CliError`, dai tipi di `spec.rs` e da limiti di `input.rs`.
  Un client riusabile può esporre errori propri e consumare i tipi di
  `nanofaas-protocol`. La CLI conserva lettura dei file, parsing delle opzioni
  e output. Lasciarlo nella CLI fino a un secondo chiamante effettivo.
- Il [compositore OpenAPI](../../crates/control-plane/build_support/openapi_composition.rs)
  riceve documenti JSON e non possiede stato di esecuzione. È già riusato dal
  build script e dai test tramite lo stesso sorgente. Un crate ha senso se
  un altro tool deve produrre lo stesso documento fuori dal build Rust.
