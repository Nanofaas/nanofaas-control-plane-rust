# Candidati a librerie e sottomoduli

Analisi del control plane e delle dipendenze del workspace, a partire da `6ffac28`
e aggiornata dopo la centralizzazione di Holt in `forecasting`. La
priorità combina utilità per un altro consumatore, chiarezza della proprietà
dello stato, superficie da mantenere e costo sulle build edge.

| Priorità | Candidato | Perimetro e condizione |
| --- | --- | --- |
| 1 | Compatibilità wire ScaleCube | Estratta nel crate privato `nanofaas-scalecube-wire`, con prove di interoperabilità Java. |
| 2 | Solver di allocazione delle repliche | Calcolo LSP/LSPr, tipi di input e output, limiti di lavoro e memoria, clock monotono passato dal chiamante. Il solver alloca soltanto lo stato del calcolo. L’asta, la quantizzazione dei flussi, la scelta dei peer e l’attuazione restano nel control plane. Valutare l’estrazione quando serve un simulatore o uno strumento di analisi. |
| 3 | Supporto Linux containerd | [`nanofaas-containerd`](../../platform/libs/containerd/Cargo.toml) è un crate autonomo usato in produzione dal provider, senza dipendenze da altri pacchetti NanoFaaS. Il prefisso delle etichette di proprietà arriva dal chiamante. Valutare un repository separato quando serve a un secondo consumatore o quando l’API è stabile. Il [runner CNI](../../platform/modules/containerd-deployment-provider/src/containerd_cni.rs) è un confine successivo per un secondo consumatore Linux. Il control plane possiede ancora identità, compensazione, catalogo e recupero. |

## Primo confine ScaleCube

Il crate [`nanofaas-scalecube-wire`](../../platform/libs/scalecube-wire/README.md)
incapsula il framing e il sottoinsieme dei messaggi ScaleCube **2.7.12** esercitato
da NanoFaaS. I primitivi di deserializzazione Java sono privati e i decoder
sono limitati ai tipi usati dal protocollo. La busta applicativa usa il codec
per header e payload. L’[adattatore](../../platform/modules/p2p-discovery/src/p2p_application_envelope.rs)
nel control plane interpreta `p2p.req`, `p2p.res` e `p2p.msg`.

Il [servizio di membership](../../platform/modules/p2p-discovery/src/p2p_membership_service.rs)
possiede anche richieste e risposte applicative, limiti d’invio, partecipazione
e pubblicazione dell’endpoint. Il [runtime](../../platform/control-plane/app/src/adapters/p2p_discovery/p2p_membership_runtime.rs)
collega `AppState`, API amministrativa, persistenza, raccolta informazioni e
selezione dei peer. Lasciarli nel control plane insieme a `send`, `broadcast`,
inventario dei nodi e offload. Valutare trasporto TCP e membership come fasi
distinte se una seconda applicazione deve entrare in un cluster misto e può
fornire configurazione e ciclo di vita propri.

Le fixture del crate sono incluse nel pacchetto Cargo. Il controllo architetturale
verifica i checksum delle catture, il grafo core e il divieto di dipendenze
inverse. Test Java–Rust, comandi e misure release sono nel
[report di verifica](../testing/control-plane-packages.md). Prima di una
pubblicazione esterna verificare provenienza, licenze e avvisi delle fixture e
definire API e versione con un consumatore indipendente.

## Confini da mantenere interni

- [`forecasting`](../../platform/control-plane/app/src/adapters/forecasting/forecasting.rs) coordina le
  finestre di osservazione, la scelta della sorgente e le interrogazioni.
  [`forecast_model`](../../platform/modules/forecasting/src/forecast_model.rs), Oracle
  e Wasm servono la stessa funzionalità di previsione. I pesi e la formula
  di aggiornamento vivono in [`nanofaas-forecasting-math`](../../platform/libs/forecasting-math/src/lib.rs).
  SOJOURN chiama la stessa formula con pesi e stato propri. Il modulo
  `concurrency-control` dichiara una dipendenza forte da `forecasting`.
- Il [solver](../../platform/modules/offload/src/offload_solver.rs) importa ancora
  `java_is_blank` per la validazione degli identificatori. Una futura
  estrazione deve preservare quella validazione e le fixture congelate senza
  una dipendenza verso il control plane.
- Il [pool HTTP](../../platform/control-plane/app/src/core/transport/http_pool.rs) ha un motore
  potenzialmente riusabile. Riferimenti delle funzioni, metriche, manutenzione
  e rilascio delle connessioni sono già collegati a più lifecycle del control
  plane. Tenerlo interno fino a un secondo chiamante con esigenze comparabili.
- Catalogo, scheduler, lifecycle dei provider e API amministrative sono
  proprietari di stato NanoFaaS. La suddivisione in moduli già documentata
  consente di lavorare sui confini senza pubblicare API ulteriori. Il provider
  Kubernetes resta un adattatore sopra `kube`.

## Sottomoduli del control plane

I primi tre confini sono moduli Rust interni e fanno parte dei contratti core.
Le feature di composizione servono quando esiste una configurazione utile in
cui l’intera funzionalità è assente.

| Priorità | Candidato | Confine e prove |
| --- | --- | --- |
| 1 | Validazione dell’input di invocazione | [`invocation_input`](../../platform/control-plane/core/execution-runtime/src/invocation/invocation_input.rs) possiede il binding del payload e il conteggio di profondità, larghezza, nodi e byte. Il chiamante passa input e limiti. L'API conserva l'ordine tra prelievo del corpo, rate limit, idempotenza e dispatch; i permessi e il lifetime del payload restano agli owner attuali. Il percorso `invocation::validate_input` è conservato. Vedi le [prove sul conteggio dei token](../../platform/control-plane/app/tests/input_shape_review.rs) e le [regressioni sul rilascio dei riferimenti](../../platform/control-plane/app/tests/input_reference_capacity.rs). |
| 2 | Formato persistente del catalogo | [`catalog_codec`](../../platform/control-plane/core/core-services/src/catalog/catalog_codec.rs) possiede versione, default Java, validazione e ordinamento dello snapshot. Lo storage conserva la lettura limitata e la sostituzione atomica; il coordinatore conserva le operazioni sui provider, la serializzazione delle mutazioni e la pubblicazione del registro. Precedenza degli errori, limite di record e riavvio sono coperti dalle [fixture del catalogo](../../platform/control-plane/app/tests/catalog_restart.rs). |
| 3 | Riutilizzo dei corpi di risposta | [`delivery_body_cache`](../../platform/control-plane/app/src/core/transport/delivery_body_cache.rs) possiede chiave, mappa debole con cap e codifica sincrona. `AppState` conserva una sola istanza, l’API seleziona la vista HTTP, `Bytes` tiene vivo il buffer fino alla consegna e i permessi restano ai proprietari attuali. La serializzazione singola per chiave e le viste distinte sono coperte da [`delivery_sharing`](../../platform/control-plane/app/tests/delivery_sharing.rs). |
| 4 | Binding di configurazione all’avvio | In [`startup_input.rs`](../../platform/control-plane/app/src/bootstrap/startup_input.rs#L1176) separare i parser e l’applicazione delle opzioni di un modulo già coeso, iniziando da containerd o forecasting. Lasciare un unico punto di precedenza CLI/ambiente, un unico inventario delle proprietà riconosciute e una sola finalizzazione di `Config`. Procedere quando si interviene su uno di questi moduli. |

La [libreria dello scheduler](../../platform/libs/scheduler/src/lib.rs)
separa motore, lavoro in attesa e worker. L’[adattatore del control plane](../../platform/control-plane/app/src/adapters/scheduler/scheduler_engine.rs)
collega il motore a `CapacityRegistry`, `DispatchLease` e alle policy di coda selezionate. Nel [pool HTTP](../../platform/control-plane/app/src/core/transport/http_pool.rs#L128) il
parsing delle destinazioni è separabile dal pool, con beneficio minore. FIFO,
lease e manutenzione condividono lo stesso stato e restano insieme.

Le regole sorgente includono oggi i file piatti del control plane. Uno
scorporo può seguire i file fratelli esistenti, come `forecasting_holt.rs`, o
estendere prima i selettori e le fixture per riconoscere una nuova gerarchia.
[Perimetro delle regole sorgente](source-rules.md).

## Altri candidati al riuso fuori dal control plane

- Il [client della CLI](../../platform/control-plane/core/http/cli/mod.rs) è un candidato per un
  secondo tool Rust che debba gestire funzioni, esecuzioni o repliche. Oggi
  dipende da `CliError`, dai tipi di `spec.rs` e da limiti di `input.rs`.
  Un client riusabile può esporre errori propri e consumare i tipi di
  `nanofaas-protocol`. La CLI conserva lettura dei file, parsing delle opzioni
  e output. Lasciarlo nella CLI fino a un secondo chiamante effettivo.
- Il [compositore OpenAPI](../../platform/control-plane/core/http/src/openapi_composition.rs)
  riceve documenti JSON e non possiede stato di esecuzione. È già riusato dal
  build script e dai test tramite lo stesso sorgente. Un crate ha senso se
  un altro tool deve produrre lo stesso documento fuori dal build Rust.
