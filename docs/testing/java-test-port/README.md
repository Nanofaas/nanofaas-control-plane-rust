# Inventario del porting dei test Java

Fonte Java `723b29faa5a41e9880553944f253352cd9172441`.
Punto di partenza Rust `17012547b6a7dd24c39c1cd55617906ec4555a7f`.
Schede attive. [CLI](cli.md) · [HTTP e OpenAPI del control plane](control-plane-api.md) · [Catalogo e lifecycle](catalog-lifecycle.md) · [Coordinamento delle repliche](replica-ownership.md) · [Protocollo condiviso](shared-protocol.md).
[Execution runtime · capacità](runtime-capacity.md) · [esiti e scadenza](runtime-execution.md) · [input](runtime-input.md) · [scheduler](runtime-scheduler.md).
[Dispatch del control plane](control-plane-dispatch.md) · [Deployment](control-plane-deployment.md) · [Riattivazione delle repliche](control-plane-wake-up.md).
[Conclusione delle invocazioni](control-plane-completion.md) · [Replay e timeout dei chiamanti](control-plane-replay-waiters.md) · [Lifecycle e ammissione dei chiamanti](control-plane-waiter-lifecycle.md) · [Retry e backoff](control-plane-retry.md).
[Routing e risposte](control-plane-service-routing.md) · [Accodamento e consegna al worker](control-plane-enqueuer.md) · [Metriche e rate limiting](control-plane-metrics-rate.md) · [Composizione e pulizia del catalogo](control-plane-composition-catalog.md).
[Quote aggregate e proprietà delle invocazioni](control-plane-quota-lifecycle.md) · [Controllo della concorrenza](concurrency-control.md) · [Autoscaler](autoscaler.md) · [Configurazione a caldo](runtime-config.md) · [Scheduler, HTTP e composizione](scheduler-http-composition.md) · [Regressioni HTTP, quote e rimozione pendente](control-plane-http-regressions.md).
[Moduli async e sync queue](queue-modules.md) · [Client Kubernetes e EndpointSlice](kubernetes-client-watch.md) · [Manifest Kubernetes](kubernetes-resource-builders.md) · [Validazione e inventario delle immagini Kubernetes](kubernetes-image-validation.md) · [Lifecycle delle risorse Kubernetes](kubernetes-resource-lifecycle.md) · [Dispatch e composizione del provider Kubernetes](kubernetes-provider.md).
[Docker · adattatori e immagini](docker-adapters.md) · [Docker · lifecycle e recupero](docker-lifecycle.md) · [Lifecycle condiviso dei provider container](container-runtime-lifecycle.md).
[containerd · adattatore runtime](containerd-runtime.md) · [containerd · configurazione, catalogo e recupero](containerd-recovery.md).
[Pool HTTP di dispatch](http-pool.md) · [Offload · dispatch e attribuzione](offload-dispatch.md) · [One-shot · solver e registro delle offerte](offload-solver-auction.md) · [One-shot · configurazione, profili e readiness](offload-configuration.md).
[One-shot · griglia e qualificazione temporale](offload-timing.md) · [One-shot · protocolli e avvio degli epoch](offload-epoch-protocol.md) · [One-shot · attivazione e routing](offload-activation-routing.md).
[One-shot · transizioni, operazioni e cluster](offload-transition-cluster.md).
[P2P · selezione e misure](p2p-selection.md) · [P2P · configurazione e persistenza](p2p-configuration.md) · [P2P · amministrazione e partecipazione](p2p-administration.md) · [P2P · informazioni dei nodi](p2p-node-information.md) · [P2P · codec e trasporto](p2p-wire-transport.md) · [P2P · lifecycle della membership](p2p-membership.md).
[Forecasting · finestre e modelli](forecasting-observations.md) · [Forecasting · API e configurazione](forecasting-api.md) · [Forecasting · WASM](forecasting-wasm.md).
[Build metadata](build-metadata.md) · [Tooling di build](build-tooling.md) · [Contratti delle librerie condivise](shared-runtime-contracts.md) · [Esempi Java e warm-echo](java-examples.md).
[Profili metriche e confini architetturali](observability-architecture.md) · [Configurazione e lifecycle del control plane](control-plane-runtime-residual.md).
[SDK Java Spring](sdk-java.md) · [SDK Java Lite](sdk-java-lite.md).
Questa è la base del [piano di porting](../../superpowers/plans/2026-12-08-java-test-port.md).

[java-sources.txt](java-sources.txt) elenca 547 sorgenti Java nelle
directory `src/test`, incluse classi di supporto. Il numero di sorgenti
non rappresenta il numero di casi. Le fixture in `src/testFixtures`
vengono esaminate insieme ai test che le usano. Suite esterne, prove
NanoLab e test di build mantengono il proprio confine di esecuzione.

[java-cases.tsv](java-cases.tsv) identifica i singoli metodi con file,
classe anche annidata, annotazione e numero di riga sulla revisione Java
fissata. Il parser JDK ha trovato 2.676 metodi, undici in più del
censimento lessicale iniziale.

| Gruppo | Sorgenti | Metodi annotati |
| --- | ---: | ---: |
| Control plane | 158 | 874 |
| Librerie platform | 71 | 459 |
| Moduli platform | 198 | 885 |
| CLI | 26 | 190 |
| SDK Java e Java Lite | 77 | 211 |
| Esempi e servizi Java | 14 | 52 |
| Tooling di build | 3 | 5 |
| Totale | 547 | 2.676 |

Il censimento riconosce le annotazioni dirette `@Test`,
`@ParameterizedTest`, `@RepeatedTest`, `@TestFactory` e
`@TestTemplate`. Il parser non risolve annotazioni composte e non espande
i dati dei test parametrizzati o dinamici. I runner restano necessari per
contare le invocazioni e stabilire quelle effettivamente abilitate. Per
esempio, i 190 metodi della CLI hanno prodotto 196 esecuzioni nella suite
Java locale.

Le schede per gruppo riportano obiettivo del caso, asserzioni e prova
Rust. Gli stati includono **equivalente**, **portato**, **parziale**,
**da portare**, **da verificare**, **deviazione approvata**, **scostamento
riprodotto**, **esterno**, **specifico Java** e **supporto**. Una voce
priva di scheda resta da esaminare. Una suite
verde o la somiglianza dei nomi dei test non provano l'equivalenza.
Un caso che usa Kubernetes, un daemon o un'integrazione esterna indica
esplicitamente quale confine è riprodotto localmente.

Per rigenerare l'inventario dalla radice di questo repository:

```sh
git -C ../nanofaas ls-tree -r --name-only 723b29faa5a41e9880553944f253352cd9172441 |
  rg '/src/test/.*\.java$' |
  diff -u docs/testing/java-test-port/java-sources.txt -
java tools/java-oracles/JavaTestInventory.java /path/to/clean-java-reference \
  docs/testing/java-test-port/java-sources.txt |
  diff -u docs/testing/java-test-port/java-cases.tsv -
python3 tools/java-oracles/verify_test_port_inventory.py
```

Per l'estrazione usare JDK 25 e una copia pulita del riferimento fissato.
Il comando non compila né esegue il codice dei test. Il parser Java
arresta l'estrazione se incontra sorgenti sintatticamente invalidi.
Il controllo della matrice cerca riferimenti nominali nelle schede.
Chiede classe e metodo per gli omonimi, e anche il modulo quando classe
e metodo coincidono. Le asserzioni, i dati parametrizzati e le feature
effettivamente esercitate richiedono le prove indicate dalle singole schede.

## Verifiche del primo incremento

- `cargo test --workspace --locked --offline` ha completato 1.778 test
  passati, 19 ignorati e zero fallimenti nel workspace core. La suite
  CLI isolata ha completato 104 test passati e 2 ignorati.
- Suite OpenAPI eseguita sul core e con build-metadata e runtime-config
  nello stesso binario. Il profilo combinato riproduce il caso Java dei
  moduli selezionati insieme.
- Test di mutazione della CLI eseguito in una copia temporanea. Usa un
  target Cargo separato per future ripetizioni, così gli artefatti della
  mutazione non interferiscono con la verifica del codice intatto.
- Suite Java CLI verificata con stub Docker locale dopo aver rilevato
  l'assenza del binario Docker sul PATH. Le prove con daemon reale hanno
  una copertura di perimetro separata.
- DeepSeek via Claude Code Spark con `--effort xhigh` ha restituito una
  revisione dei gruppi CLI exec, invoke, enqueue e config, più le
  proposte per il polling terminale, il budget di esecuzione e la policy degli header. Le
  proposte sono state corrette per le firme dei fixture e verificate
  con Cargo locale.

## Verifiche del secondo incremento

- Nel workspace core, `cargo test --workspace --locked --offline` ha completato
  1.795 test passati, 19 ignorati e nessun fallimento. La suite
  `m3_async_queue` con feature esplicita ha passato 25 test.

- Le schede CLI nominano tutti i 190 metodi annotati dell'inventario
  Java. Le prove locali della CLI Rust passano in 116 casi, con due
  test ignorati. I test deploy esercitano build simulato e richieste
  effettive su loopback.
- Due suite HTTP Rust verificano l'ingress prima della quota e del
  replay, anche con una chiave che ha già un esito. Passano 14 test.
- DeepSeek ha proposto i casi per il flag di sostituzione di deploy e la
  matrice dei campi immutabili. La revisione ha corretto argv, path, casi
  di omissione e campi del DTO rispetto alle convenzioni reali.
- Il parser JDK ha rigenerato lo stesso inventario. Una fixture ha
  verificato annotazione qualificata sulla stessa riga, classe annidata,
  caso parametrizzato e assenza di falsi positivi da una stringa.
  Una fixture non valida ha verificato l'arresto con errore.

## Verifiche del terzo incremento

- La scheda [HTTP e OpenAPI del control plane](control-plane-api.md) ora
  nomina tutti i 137 metodi annotati nel package Java `controlplane.api`.
  Gli stati parziali e da verificare indicano le asserzioni ancora aperte.
  Il resto del control plane e degli altri gruppi segue l'inventario complessivo.
- Nella copia Java fissata, le suite selezionate hanno passato 95
  invocazioni senza fallimenti. Sono 7 per le repliche, 18 per il controller
  delle funzioni, 12 per la validazione, 7 per le osservazioni degli arrivi,
  47 per il controller delle invocazioni e 4 casi parametrizzati GraalVM.
- Il workspace Rust core ha passato 1.798 test con 19 ignorati.
  I 22 casi mirati delle repliche e del lifecycle gestito usano il provider
  Kubernetes e un'API simulata su loopback. La suite `m3_async_queue` con
  la feature esplicita ha passato 25 test. Il test aggiuntivo mirato al
  claim in ammissione ha passato entrambe le forme HTTP con la stessa feature.
- Le suite `retry_callback` (core) e `m3_sync_queue` (feature esplicita)
  hanno passato 13 test ciascuna. Le finestre di osservazione forecasting
  sono verificate sia nel core sia con `forecasting,async-queue`, con
  status HTTP 202 e conteggio separato degli arrivi asincroni nella composizione.
- DeepSeek via Claude Code Spark con `--effort xhigh` ha confrontato
  tutti e sette i casi delle repliche. La revisione ha riusato i test positivi
  esistenti, raggruppato i quattro rifiuti in una matrice e aggiunto la
  rilettura del Deployment richiesta dal provider dopo la modifica a zero.

```sh
cargo test --locked --offline --workspace
cargo test --locked --offline -p nanofaas-control-plane \
  --features async-queue --test m3_async_queue
cargo test --locked --offline -p nanofaas-control-plane \
  --features async-queue --lib pending_claim_uses_function_deadline_before_reserving_a_result_waiter
cargo test --locked --offline -p nanofaas-control-plane \
  --features sync-queue --test m3_sync_queue
cargo test --locked --offline -p nanofaas-control-plane \
  --features forecasting,async-queue --lib forecasting_observes_only_external_valid_ingress_for_the_active_generation
```

Nella copia pulita Java con Gradle e JDK 25 già disponibili:

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*FunctionControllerReplicaTest' --tests '*FunctionControllerTest' \
  --tests '*ValidationTest' --tests '*ExternalArrivalObservationTest' \
  --tests '*InvocationControllerTest' --tests '*ErasedResponseBodyHintsTest'
```

## Verifiche del quarto incremento

- [Catalogo e lifecycle](catalog-lifecycle.md) ora copre tutti i 38 metodi
  di `FunctionCatalogTest`, `FunctionCatalogMutationContractTest`,
  `FunctionCatalogRestorerTest` e `FunctionRegistryPersistenceTest`.
  Le quattro suite originali Java passano 38 invocazioni senza fallimenti.
- Nel workspace Rust core passano 1.803 test, con 19 ignorati e nessun
  fallimento. Le nuove prove comprendono due rimozioni pendenti indipendenti
  e un avvio che si interrompe quando la riconciliazione riesce e il
  salvataggio finale del catalogo fallisce.
- Le prove Rust distinguono uno scale o un PATCH già applicato da una
  nuova mutazione usando il percorso di scrittura reale. La prova a
  processo controlla anche che il PATCH identico conservi lo stesso file.
- DeepSeek via Claude Code Spark con `--effort xhigh` ha proposto il
  caso di proprietà risorse ignota già al confine del catalogo. La
  revisione ha verificato l'esistenza della prova per rename fallito nel
  catalogo Rust e ha aggiunto le asserzioni di ricaricamento, IO e rifiuto
  di un record invalido in scrittura.
- Per le osservazioni degli arrivi, ho rivisto la proposta DeepSeek
  arrivata dopo la verifica locale. La prova accettata usa finestre con
  clock esplicito, così una lettura a finestra già chiusa non maschera un
  arrivo spurio. Distingue inoltre il profilo `sync-queue` senza coda
  asincrona configurata dalla composizione con `async-queue`.

```sh
cargo test --locked --offline --workspace
cargo test --locked --offline -p nanofaas-control-plane --lib catalog::tests
cargo test --locked --offline -p nanofaas-control-plane \
  --lib kubernetes_provider_tests::managed_lifecycle::
cargo test --locked --offline -p nanofaas-control-plane \
  --test catalog_restart --test catalog_resource_review
```

Nella copia pulita Java con Gradle e JDK 25 già disponibili:

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*FunctionCatalogTest' --tests '*FunctionCatalogMutationContractTest' \
  --tests '*FunctionCatalogRestorerTest' --tests '*FunctionRegistryPersistenceTest'
```

## Verifiche del quinto incremento

- [Catalogo e lifecycle](catalog-lifecycle.md) ora riconcilia altri 38
  metodi del resolver, del servizio delle funzioni, della capacità e dei
  lock. Le sette suite originali Java passano 38 invocazioni.
- Nel workspace Rust core passano 1.808 test, con 19 ignorati e nessun
  fallimento. Passa anche la prova di selezione dell'autoscaler nella
  composizione Kubernetes con `sync-queue`.
- Le nuove prove Rust distinguono il vincitore di una registrazione
  concorrente dai duplicati, osservano un DELETE in coda durante il
  provisioning e controllano il catalogo prima e dopo il teardown.
  Un PUT repliche in attesa non impedisce la lettura delle repliche pronte.
- Il [confronto dei default DEPLOYMENT](resolver-scaling-difference.md)
  riproduce le differenze nella selezione dell'autoscaler e nel limite
  `STATIC_PER_POD`. I controlli positivi usano una strategia e target
  espliciti. La normalizzazione per nuove registrazioni è in attesa di
  decisione. Il catalogo esistente non è stato modificato.
- L'incarico DeepSeek `xhigh` sul resolver ha raggiunto il timeout. La
  seconda richiesta, sulla lettura durante lo scale, non ha prodotto
  una revisione utilizzabile. Codex ha concluso il confronto e ha
  verificato le asserzioni in locale.

```sh
cargo test --locked --offline --workspace
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue \
  --lib deployment_autoscaler_requires_explicit_internal_strategy
```

Nella copia pulita Java con Gradle e JDK 25 già disponibili:

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*FunctionSpecResolverTest' --tests '*FunctionServiceConcurrencyTest' \
  --tests '*FunctionOperationLocksTest' --tests '*RegistryDefaultsConfigurationTest' \
  --tests '*FunctionServiceManagedDeploymentTest' --tests '*CoreCapacityRegistrationTest' \
  --tests '*FunctionNotFoundExceptionTest'
```

## Verifiche del sesto incremento

- [Coordinamento delle repliche](replica-ownership.md) riconcilia 38
  metodi del coordinatore, dei target di dispatch, delle lease e del
  ripristino. La [scheda catalogo](catalog-lifecycle.md#cancellazione-parziale-d23)
  aggiunge 9 casi su cancellazione parziale, GraalVM e costo dello
  snapshot. Le undici suite Java originali passano 47 invocazioni.
- Il workspace Rust core passa 1.809 test, con 19 ignorati e nessun
  fallimento. La composizione pubblica one-shot passa le 20 prove Docker
  simulate selezionate. Il rifiuto di scala e registrazione durante una
  cancellazione parziale passa anche nella prova isolata del core.
- DeepSeek `xhigh` ha confrontato la TTL Java con la condivisione delle
  sole letture concorrenti in Rust. La prova accettata verifica anche
  che una lettura successiva ripeta l'I/O, che il 403 non diventi un
  conteggio zero e che la nuova osservazione prevalga su quella vecchia.
- Le prove Rust verificano che durante uno scale sospeso rimangano
  possibili le letture e il dispatch verso repliche pronte. Nella
  composizione one-shot, il rilascio dopo il drenaggio restituisce la
  concorrenza ordinaria configurata.
- Durante la lease one-shot, il PUT manuale e il PATCH restituiscono 409
  `REPLICA_CONTROL_OWNED` come Java.
  [Prova di ownership](replica-ownership.md#rifiuti-http-con-piano-one-shot-pubblicato)

```sh
cargo test --locked --offline --workspace
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue \
  --lib docker_one_shot
```

Nella copia pulita Java con Gradle e JDK 25 già disponibili:

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*ManagedDeploymentCoordinatorTest' --tests '*ManagedTargetResolutionTest' \
  --tests '*ReplicaLeaseDrainTest' --tests '*ReplicaAdmissionOwnershipTest' \
  --tests '*ReplicaOwnershipTest' --tests '*ReplicaAdmissionExpiryTest' \
  --tests '*ZeroReadyDispatchTest' --tests '*FunctionRestoreRetryTest' \
  --tests '*FunctionServicePartialDeprovisionTest' --tests '*FunctionCatalogRuntimeHintsTest' \
  --tests '*FunctionCatalogCostMeasurementTest'
```

## Verifiche del settimo incremento

- Sono classificati tutti i 164 metodi Java del package del registro.
  La [scheda del catalogo](catalog-lifecycle.md) documenta anche le
  coperture parziali. Le due suite Java dell'incremento passano 41 test.
- Il workspace Rust core passa 1.810 test, con 19 ignorati e nessun
  fallimento. Nella composizione Kubernetes passa anche la prova sul
  binario che verifica la chiusura di entrambe le porte fino al termine
  della riconciliazione all'avvio.
- Le prove di lifecycle verificano il rifiuto dello scale accodato
  durante un DELETE parziale, l'assenza di riscritture per i retry
  identici e l'assenza di scritture sul provider per un duplicato.
- DeepSeek `xhigh` ha raggiunto il timeout durante la revisione del
  recupero dopo il DELETE. Codex ha verificato il caso in locale.
- L'[issue Rust #2](https://github.com/Nanofaas/nanofaas-control-plane-rust/issues/2)
  riporta le riproduzioni per i default di scalabilità e le operazioni
  HTTP durante il controllo one-shot delle repliche.

```sh
cargo test --locked --offline --workspace
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider --test catalog_restart \
  listeners_open_only_after_managed_reconciliation_finishes
```

Nella copia pulita Java con Gradle e JDK 25 già disponibili:

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*FunctionServiceTest' --tests '*FunctionApplicationPendingRecoveryTest'
```

## Verifiche dell'ottavo incremento

- [Capacità e conservazione](capacity-retention.md) riconcilia tutti i
  16 metodi Java dei due package del control plane. I 16 test originali
  passano. I package omonimi della libreria `execution-runtime` hanno
  voci distinte nell'inventario.
- Sono portate le prove per identità di generazione e scadenza senza
  richieste di un'esecuzione mai avviata. La prova di scadenza verifica
  anche la notifica al waiter, l'esito conservato e il join del task.
- DeepSeek `xhigh` ha riesaminato gli orologi e l'ordine di pubblicazione.
  La verifica attende il canale di notifica, evitando di dedurre la
  consegna da un contatore. Il lock dello store protegge congiuntamente
  la rimozione del record e la pubblicazione dell'esito.
- Il workspace Rust passa 1.812 test, con 19 ignorati e nessun fallimento.
  La regressione sulla notifica fa parte di questo conteggio.
- Nella [scheda della libreria execution-runtime](runtime-capacity.md)
  sono classificati i primi 10 metodi di capacità. La baseline Java
  passa tutti i 60 casi del package. La suite mirata Rust passa 25 test,
  inclusa la nuova prova del rilascio concorrente delle lease di una
  generazione in ritiro mentre la sostituta è ancora occupata.

```sh
cargo test --locked --offline --workspace
cargo test --locked --offline -p nanofaas-control-plane --lib \
  background_retention_expires_unstarted_execution_without_requests
```

Nella copia pulita Java con Gradle e JDK 25 già disponibili:

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*FunctionGenerationTest' --tests '*InvocationCapacityConfigurationTest' \
  --tests '*ExecutionExpiryOwnershipTest' --tests '*ExecutionStoreBindingTest'
```

## Verifiche del nono incremento

- La [scheda della capacità di execution-runtime](runtime-capacity.md)
  riconcilia tutti i 60 metodi Java del package. La combinazione tra
  aumento di quota e cambio di generazione è classificata come
  copertura parziale. Le sette suite Java passano 60 test.
- Le nuove prove Rust fanno competere le ammissioni per quote di
  esecuzione e di input, verificano il rifiuto dopo il fence di
  shutdown, e dimostrano che le guardie della vecchia generazione
  continuano a gravare sulle quote senza rilasciare quelle della
  nuova. Le prove del registro coprono anche il limite effettivo
  ridotto e il progresso mentre un callback è sospeso.
- DeepSeek `xhigh` ha rivisto le prove su quote e lock. Le verifiche
  Rust distinguono il progresso durante le operazioni esterne dalla
  granularità dei lock interni Java.
- La prova con `async-queue` passa e mantiene gli stessi byte canonici
  mentre il trasporto precedente e il retry sono entrambi ancora
  aperti. Le composizioni core e async usano lo stesso percorso per
  il binario avviato dai test di integrazione. Le esecuzioni che
  condividono il target Cargo sono quindi state ripetute in sequenza. Il
  workspace core ha passato 1.816 test, con 19 ignorati e nessun
  fallimento nella riesecuzione in sequenza.
- La baseline del package Java `execution` della stessa libreria
  passa tutti gli 86 test. Il loro confronto con Rust resta aperto.

## Verifiche del decimo incremento

- Classificati tutti gli 86 casi Java di [esiti e scadenza](runtime-execution.md)
  e i 10 di [input](runtime-input.md). Tutte le 96 invocazioni Java
  passano. Con i 60 casi di capacità già riconciliati, le tre schede
  coprono 156 metodi sui 327 inventariati nella libreria.
- Il workspace Rust passa 1.818 test, con 19 ignorati e nessun
  fallimento. La suite core contiene la prova delle risposte tardive
  sul replay keyed, la prova dei JSON raw profondi e larghi e la
  gara tra abbandono e scadenza dei claim. Le prove estese esercitano
  il reset del tempo del tentativo, il replay oltre il TTL compatto
  e l'espulsione con due budget distinti.
- La revisione DeepSeek `xhigh` ha distinto le invarianti pubbliche
  dagli oggetti mutabili JVM. Per la compattazione degli esiti e la
  scadenza amministrativa sono state verificate le transizioni
  effettive nei sorgenti e nei test locali.
- La baseline locale del package separato
  `it.unimib.datai.nanofaas.execution` passa 210 invocazioni in 19
  suite. I 171 metodi inventariati includono parametrizzazioni e
  restano da confrontare con il motore e le policy Rust.

## Verifiche dell'undicesimo incremento

- La [scheda dello scheduler](runtime-scheduler.md) riconcilia 133
  dei 171 metodi Java del package. La baseline passa tutte le 210
  invocazioni delle 19 suite. I 38 metodi ancora da esaminare
  riguardano il coordinatore dei tentativi, i casi sul lookup delle
  deadline, il modello randomizzato e lo stimatore di attesa.
- Il workspace Rust passa 1.823 test, con 19 ignorati e nessun
  fallimento. La composizione pubblica con runtime-config e le
  due code passa 5 prove, compreso il rifiuto della strategia sconosciuta.
- Le regressioni portate con la revisione DeepSeek `xhigh`
  esercitano cambio di strategia, coda pronta e ritardata,
  concorrenza per l'ultimo posto e rimozione in sei fasi. Il controllo
  dei grafi Cargo passa nelle quattro composizioni rilevanti e le
  11 fixture architetturali passano.

## Verifiche del dodicesimo incremento

- I 171 metodi dello [scheduler](runtime-scheduler.md) sono tutti
  classificati. Con capacità, esiti e input, i 327 metodi della
  libreria Java `execution-runtime` hanno ora una scheda.
- La suite Rust passa 1.829 test, con 19 ignorati e nessun fallimento.
  Passano anche le 5 prove con runtime-config ed entrambe le code.
  Le nuove verifiche coprono 10.000 operazioni del motore, i ticket
  senza deadline in una coda mista, l'unicità del retry a fronte di
  due risposte, il drenaggio fisico attraverso uno switch e i limiti
  dello stimatore.
- Il modello è stato rivisto con DeepSeek `xhigh`. Verifica la
  conservazione dei ticket senza replicare le policy di ordinamento.
  Il modello Java esercita nello stesso scenario anche il retry del
  coordinatore, che qui è verificato in test distinti.
- La matrice architetturale ha completato 2.501 grafi Cargo senza errori.
  Il controllo risolve dipendenze normali e di build. Esclude quelle
  dev dal grafo risolto e verifica tutti i tipi di dichiarazioni degli
  archi tra crate del workspace.
- La [issue Rust #3](https://github.com/Nanofaas/nanofaas-control-plane-rust/issues/3)
  documenta la prova su loopback dell'attribuzione del nodo offload.
  Anche con il nodo atteso dichiarato dal control plane remoto, l'header
  manca sia alla prima risposta sia al replay. Il backend riceve una
  sola richiesta. La prova inietta l'attribuzione lato HTTP del seller.

## Verifiche del tredicesimo incremento

- La [scheda dispatch](control-plane-dispatch.md) mappa tutti i 51
  metodi del pacchetto Java. La baseline locale ha eseguito 59 casi
  dispatch più 14 casi del coordinatore offload, senza fallimenti.
- Cinque nuove prove Rust coprono envelope marcati, output JSON raw,
  errori di parsing e forme di `Retry-After`. Il workspace core ha
  eseguito 1.834 test con successo, 19 ignorati e zero fallimenti.
- DeepSeek `xhigh` ha esaminato i casi di frontiera del trasporto. Il
  confronto con la baseline Java ha confermato il 502 `EXTERNAL_ERROR`
  per un body marcato malformato. La sottoscrizione Reactor resta
  specifica di Java. Nella scheda sono espliciti i casi ancora parziali.
- Avviata la verifica deployment. La baseline Java del pacchetto ha
  eseguito 48 casi in quattro classi, senza fallimenti. Confrontare
  selezione del provider, fallback, generazioni e snapshot con i test
  Rust esistenti prima di aggiungere nuove prove.

## Verifiche del quattordicesimo incremento

- La [scheda deployment](control-plane-deployment.md) mappa i 47 metodi
  Java. La build Rust con Kubernetes, autoscaler e coda sincrona ha
  completato 1.385 test di libreria, con 11 ignorati e zero fallimenti.
- Una nuova prova positiva verifica che il GET delle repliche di una
  funzione termini mentre un GET per un'altra funzione è sospeso.
  Entrambe usano lo stesso provider e la stessa API simulata.
- Il riproduttore della lettura Kubernetes ha confermato un HTTP 200
  con il conteggio della generazione ritirata. DeepSeek `xhigh` ha
  rivisto il disegno della gara. Il test esiste come prova diagnostica
  da attivare esplicitamente, in attesa di decisione sul prodotto.
  La prova verifica che la nuova registrazione conservi il suo valore.
- Baseline per il prossimo gruppo wake-up del pacchetto service Java:
  49 casi passati in quattro classi. Le prove esistenti del binario Rust
  con Kubernetes simulato passano 4 casi, con il round trip scale-to-zero
  ignorato perché usa il periodo di inattività di produzione. Questi
  risultati precedono la mappatura caso per caso di quel gruppo.

## Verifiche del quindicesimo incremento

- La [scheda riattivazione](control-plane-wake-up.md) distingue i 41
  metodi Java, corrispondenti a 49 casi locali passati.
- Sette prove del binario Rust passano con Kubernetes e runtime
  simulati, incluso il round trip scale-to-zero eseguito esplicitamente.
  I nuovi casi verificano la chiusura del primo GET bloccato alla
  scadenza, un intervallo di poll superiore al budget e un nuovo GET
  dopo un 403 successivo allo scale-up. DeepSeek `xhigh` ha rivisto le
  asserzioni di ordinamento e la conferma della cancellazione.
- La baseline locale per la conclusione delle invocazioni ha passato
  50 casi Java in sette classi. Le prime corrispondenze Rust sono nei
  test di retry, callback, timer e scadenza amministrativa. Il confronto
  caso per caso di quel gruppo resta aperto.

## Verifiche del sedicesimo incremento

- La [scheda di conclusione](control-plane-completion.md) mappa i 50
  metodi Java di sette classi. Sono espliciti i casi ancora parziali,
  incluse le metriche e il mancato fallback per il fallimento di un peer.
- La prova su expiry prepara il retry prima della scadenza e verifica che
  due rifiuti tardivi lascino intatti esito e archivio. Il test HTTP con
  `Retry-After` confronta le somme Prometheus e verifica che il servizio
  del primo tentativo contribuisca al totale end-to-end. Il successo
  offload ora verifica un singolo campione sul nodo di origine.
- Le suite mirate sono passate in locale. Quattro prove timer nel core,
  sei nella composizione async + sync, una prova di expiry in ciascuna
  composizione e una prova offload via HTTP su loopback.
- DeepSeek `xhigh` ha rivisto le precondizioni e i controlli contro i
  falsi positivi. Il conteggio dei tentativi da solo non prova l'origine
  del timer end-to-end. Il test confronta anche le durate.
- La baseline per replay, idempotenza e waiter ha passato 26 casi Java
  in otto classi. Resta la mappatura delle corrispondenti prove Rust.

## Verifiche del diciassettesimo incremento

- La [scheda replay e waiter](control-plane-replay-waiters.md) mappa
  25 metodi Java e distingue i dettagli di rappresentazione da quelli
  osservabili via HTTP.
- Le prove Rust verificano replay asincrono di errore e timeout, una
  singola ammissione per replay live e archiviati, e il 408 durante un
  offload in corso con un unico POST sul peer e successo per l'owner e
  il replay. DeepSeek `xhigh` ha rivisto ordine degli eventi, segnale di
  ingresso al backend e controllo degli header.
- Passati 47 test core in tre suite, 37 test con entrambe le code e la
  prova offload via HTTP. La prova timeout asincrono esercita la scadenza
  della coda prima del limite massimo di vita, come descritto nella scheda.
- Passati anche i cinque casi Java di `IdempotencyKeyLifetimeTest` e i
  30 casi della prossima baseline su lifecycle, cancellazione e ammissione
  dei waiter. La mappatura di questi 30 casi resta aperta.

## Verifiche del diciottesimo incremento

- La [scheda lifecycle](control-plane-waiter-lifecycle.md) mappa tutti
  i 30 casi Java. Le prove distinguono la conclusione logica dal
  drenaggio del trasporto e dalla liberazione delle quote.
- La prova di scadenza aziona la sweep dopo aver osservato il POST e
  verifica che la connessione chiuda prima dello shutdown, che la
  capacità sia rilasciata e che l'esito resti leggibile tramite GET.
  La prova sui waiter mantiene invariato lo snapshot durante cento
  rifiuti 429 e confronta otto replay concorrenti di un solo risultato.
- Il riesame DeepSeek `xhigh` ha richiamato la necessità di distinguere
  i tre budget. Il test usa un istante monotono controllato e verifica
  il codice della scadenza amministrativa separatamente da EOF.
- Il workspace core ha completato 1.837 test con successo, 20 ignorati
  e zero fallimenti. Le due regressioni sono passate anche nella build
  con entrambe le code abilitate.
- Il gruppo successivo su retry e backoff ha passato 43 casi Java in
  cinque classi, inclusi i parametri delle prove del servizio.

## Verifiche del diciannovesimo incremento

- La [scheda retry](control-plane-retry.md) mappa i 28 metodi Java
  corrispondenti a 43 casi della baseline.
- Le prove Rust verificano un 408 isolato durante Retry-After, successo
  e replay con un solo ID, una sola ammissione e un solo retry. Il
  gateway sync conserva il 429 originale quando l'hint non rientra nel
  limite della coda. La suite copre anche il recupero da una chiusura
  del socket e i due ordini possibili fra risposta marcata e callback.
- Passati 28 test mirati nel core e 66 con entrambe le code. DeepSeek
  `xhigh` ha rivisto le asserzioni su tempistiche e doppie ammissioni.
- Il gruppo su routing del servizio e mapping delle risposte ha passato
  50 casi Java in sei classi. Resta il confronto caso per caso.

## Verifiche del ventesimo incremento

- La [scheda routing e risposte](control-plane-service-routing.md) mappa
  tutti i 47 metodi Java della baseline da 50 casi. Il callback di errore
  senza dettagli produce lo stesso risultato per il waiter, il GET e due
  replay eseguiti prima e dopo il drenaggio fisico. I replay riusano l'ID
  e non inviano un secondo POST.
- La coda satura distingue chiavi mancanti o vuote da una chiave che trova
  un esito. Lo scrape verifica ammissioni, rifiuti e replay sync e async
  sulla stessa funzione. Passati 47 test mirati core e 61 con entrambe
  le code. DeepSeek `xhigh` ha rivisto le precondizioni delle prove.

## Verifiche del ventunesimo incremento

- La [scheda accodamento](control-plane-enqueuer.md) mappa 35 metodi in
  quattro classi Java, tutti passati in locale. Sono distinti gli invarianti
  del servizio dagli interleaving specifici di timer ed executor Java.
- Con un POST aperto e un ticket pendente, il rifiuto a coda piena
  lascia invariati coda e ownership. La chiave rifiutata può essere
  riusata e i tre ammessi producono esattamente tre POST. Il percorso
  asincrono disabilitato risponde 501 senza ID e senza nuove riserve.
  Passati 52 test con entrambe le code.
- La suite unitaria core senza feature ha passato 1.353 test, con
  11 ignorati. Per compilare la prova di scadenza amministrativa
  anche nel core, i due campi della fixture dedicati alle code usano
  lo stesso vincolo di compilazione di `Config`.
- DeepSeek `xhigh` ha rivisto gli effetti da osservare oltre allo status
  e la distinzione tra consegna al worker e conclusione del waiter.
  Restano prove mirate sui timestamp creati dal gateway e sulle gare
  fra pubblicazione, conclusione e sostituzione di generazione.

## Verifiche del ventiduesimo incremento

- La [scheda metriche e rate limiting](control-plane-metrics-rate.md)
  mappa 23 metodi Java di cinque classi, tutti passati in locale.
- La prova su due generazioni verifica che la vecchia esecuzione
  concluda con successo e che solo la nuova invocazione incrementi i
  contatori della sostituta. La prova Prometheus legge i bucket del
  timer di cambio scheduler al primo scrape di ADVANCED e SOAK e
  verifica il massimo in BASIC.
- Passati 12 test mirati core su contatori, timer e configurazione del
  limite e 17 test con entrambe le code su contatori e timer.
- Dopo il riesame DeepSeek `xhigh`, il test del rate limiter verifica
  due nuove ammissioni quando il limite sale da 2 a 4 nella stessa
  finestra, come in Java. Lo scrape iniziale verifica anche la somma
  del timer a zero.
- Passati i 19 casi Java del gruppo successivo su composizione del
  core e dei provider, inizializzazione nativa e pulizia del catalogo.

## Verifiche del ventitreesimo incremento

- La [scheda composizione e pulizia](control-plane-composition-catalog.md)
  classifica tutti i 19 casi. Tredici hanno un equivalente nel
  comportamento Rust o nella composizione Cargo, due hanno nuove prove
  e quattro verificano meccanismi specifici di GraalVM Native Image.
- La prima prova controlla la mappa interna delle metriche dopo ognuna
  delle 1.000 registrazioni rimosse. La seconda carica osservazioni
  Kubernetes per 32 nomi distinti e prova che ogni rimozione lascia
  vuota la mappa dei servizi e libera il record del provider. La prova
  di riconciliazione verifica anche una sola lista e un solo watch.
- DeepSeek `xhigh` ha rivisto le prove di ownership. Gli snapshot esposti
  servono come controllo aggiuntivo. Le asserzioni di pulizia leggono
  direttamente lo stato del proprietario, così un filtro di esportazione
  non può nascondere record trattenuti.
- Passati 40 test mirati core, 53 test del provider Kubernetes e tre
  prove di avvio del binario con API Kubernetes su loopback. La gara di
  status già segnalata nell'issue #4 resta ignorata. Il grafo normal/build
  del core è privo dei client Kubernetes, presenti nella composizione
  con il provider.

## Verifiche del ventiquattresimo incremento

- La [scheda quote aggregate](control-plane-quota-lifecycle.md) classifica
  27 metodi Java di quattro classi. Le prove distinguono conclusione
  logica, rilascio del waiter e drenaggio fisico. Le combinazioni di
  scadenza amministrativa e offload indicano le lacune ancora aperte.
- La nuova prova usa due destinazioni HTTP indipendenti e tre
  configurazioni che isolano la quota di esecuzione, input o waiter.
  Dopo ciascuno dei mille rifiuti input lo snapshot resta invariato.
  La seconda destinazione riceve un solo POST dopo il rilascio della
  prima, anche dopo aver rigiocato la sua chiave.
- DeepSeek `xhigh` ha rivisto l'isolamento delle quote e la necessità
  di controllare l'assenza di prenotazioni residue e di un binding
  idempotente creato dal rifiuto. Sono passati 50 test core mirati
  e 60 test con entrambe le code.
- Una prova unitaria aggiuntiva verifica che l'aggiornamento delle
  metriche scarti sia successi sia errori della generazione ritirata.
- La baseline del controllo della concorrenza ha eseguito tutti i
  68 casi Java tra le composizioni sync e async, incluse due regole
  ArchUnit dichiarate come campi. In Rust sono passate 24 prove
  unitarie mirate e quattro prove HTTP già esistenti. Resta il confronto
  caso per caso tra gli oracoli, le prove di wiring e gli aggiornamenti
  del governor durante il dispatch.

## Verifiche del venticinquesimo incremento

- La [scheda concorrenza](concurrency-control.md) classifica 66 metodi e
  due regole ArchUnit. Distingue le formule già coperte dai casi di
  integrazione, soprattutto osservazioni dal provider e budget tra
  più funzioni.
- Il PATCH del tetto da 2 a 8 fa salire il limite effettivo da 2 a 4.
  Su indicazione di DeepSeek `xhigh`, la nuova prova verifica quattro
  lease fisici attivi e una quinta richiesta ancora in coda. La
  regressione copre i profili FunctionQueue e SyncQueue.
- La decisione D21 è ora verificata via HTTP con una modalità omessa.
  Il limite resta quello configurato e il label attivo è FIXED.
  Passate 24 prove unitarie mirate e le suite HTTP nelle tre
  composizioni con controller, rispettivamente cinque, quattro e
  cinque test con async, sync ed entrambe le code.
- La prova su Kubernetes simulato ha riprodotto la divergenza del
  governor per STATIC_PER_POD. Con tre repliche pronte e target
  due, Rust applica 2 e la semantica Java richiede 6. La scheda
  riporta il comando del riproduttore, ignorato nella suite ordinaria.
- La baseline Java del modulo autoscaler ha passato 85 casi locali,
  inclusi i parametri e le regole ArchUnit. I risultati restano da
  ricondurre ai 77 metodi dell'inventario e alle prove Rust.

## Verifiche del ventiseiesimo incremento

- La [scheda autoscaler](autoscaler.md) classifica 77 metodi e due
  regole ArchUnit, per 85 casi eseguiti. Restano distinti i contratti
  di calcolo, le scritture del provider e le serie Prometheus.
- La prova su due deployment Kubernetes verifica, dopo due GET
  fallite e osservate, che solo la funzione sana riceva la scrittura
  per passare da uno a due. Su indicazione di DeepSeek `xhigh`, il
  controllo verifica sia le richieste della fixture sia le decisioni
  pubblicate. La prova temporale conserva invece il target durante
  il rollout e permette la riduzione al primo calo reale di domanda.
- Passate nove prove autoscaler, 23 prove di scaling con una
  sovrapposizione e la prova binaria dei gauge. Le prove Kubernetes
  usano un'API simulata su loopback.
- Nel confronto dei contratti sono emerse la serie
  `gateway_service_target_load` usata dai pannelli Helm Java e le
  due proprietà dei default globali min/max, assenti dall'implementazione
  Rust esaminata. Le lacune sono registrate nella scheda. La serie
  `gateway_service_target_load` è stata poi aggiunta.
- Per runtime-config, il gruppo successivo, sono passati in locale
  35 casi Java, incluse due regole ArchUnit.

## Verifiche del ventisettesimo incremento

- La [scheda configurazione a caldo](runtime-config.md) classifica 33
  metodi e due regole ArchUnit. I rifiuti amministrativi, le decisioni
  del motore e i callback specifici delle estensioni Java sono
  esplicitati per ciascun caso.
- Dopo il PATCH che porta la quota di esecuzione da due a uno,
  entrambi i POST già aperti arrivano a successo. Il primo rilascio
  lascia l’occupazione a uno e la nuova richiesta riceve ancora il
  429 tipizzato. Dopo il secondo rilascio la stessa chiave può
  ottenere un esito, rigiocato senza un altro POST. DeepSeek `xhigh`
  ha rivisto gate, quota osservata e contatore dei POST.
- Le prove amministrative verificano la fusione con i valori
  esistenti, i rifiuti esclusi dal timer, la revisione anche per un
  PATCH senza modifiche e il 503 senza switch a revisione esaurita.
  Rimane parziale la prova che collega un rifiuto del motore allo
  stesso 503 attraverso il PATCH.
- Passate cinque prove HTTP core, sei HTTP con entrambe le code,
  due del worker amministrativo e 28 mirate al cambio di scheduler.
- Per il gruppo successivo, la baseline Java locale ha passato 18
  casi nel modulo async-queue e 43 nel modulo sync-queue.

## Verifiche del ventottesimo incremento

- La [scheda delle code](queue-modules.md) riconcilia 53 metodi Java
  annotati e quattro regole ArchUnit con 61 esecuzioni. Le nuove
  asserzioni verificano l’arresto della manutenzione dopo il join,
  la rimozione delle metriche del proprietario e il rilascio
  indipendente di generazioni con lease fisici. Sono passate 68
  prove unitarie mirate e la prova delle generazioni. Nelle suite
  HTTP sono passate 24 prove async, 13 sync e sei runtime-config.
- La prova esplicita sul namespace `sync-queue` ha riprodotto il
  404 di Rust. L’API Java può leggere e aggiornare cinque parametri
  correlati con una revisione unica. Rust li legge all’avvio. Il
  riproduttore è ignorato nella suite ordinaria.
- Le cinque schede Kubernetes riconciliano tutti i 131 metodi
  annotati del provider. Di questi, 87 hanno prove equivalenti e
  15 sono coperti dalle prove aggiunte o estese. Dieci restano
  parziali, 17 sono specifici Java e due documentano deviazioni.
  La baseline Java del modulo ha passato 135 esecuzioni, incluse
  invocazioni parametrizzate e regole di architettura.
- La suite unitaria Kubernetes Rust ha passato 379 prove. Resta
  ignorato il riproduttore della risposta da una generazione
  superata su `/replicas`. La suite comprende 41 prove EndpointSlice,
  11 dei manifest, sette sulla validazione delle immagini e la prova
  con due pool alla chiusura del provider. Il confronto con il chart
  Java fissato verifica i tre alias delle metriche standard. Le prove
  di distribuzione con un adapter in esecuzione restano separate.
- DeepSeek via Claude Code Spark con `--effort xhigh` ha rivisto le
  code, la continuità del watcher e le verifiche sulla validazione
  delle immagini. Per i manifest la prima chiamata ha restituito
  una richiesta di strumenti e la seconda è scaduta. Il confronto
  delle asserzioni Java con il corpus dei manifest è stato svolto
  in locale.

## Verifiche del ventinovesimo incremento

- Le schede Docker riconciliano i 94 metodi annotati del provider
  container, 49 per adattatori, configurazione e immagini e 45 per
  lifecycle, identità e recupero. Gradle ha eseguito 108 casi Java,
  con 103 passati e cinque saltati perché il daemon Docker locale
  non era disponibile.
- Sono passate 48 prove CLI, 115 prove Docker in libreria, 11 prove
  del runner subprocess e sei prove del binario. Tre prove del
  binario usano loopback e tre una rete nominata simulata con namespace
  Linux privati. La suite Docker in libreria lascia due prove
  ignorate nella configurazione ordinaria.
- La nuova prova CLI confronta l’ARGV integrale. Con risorse assenti
  non aggiunge flag CPU, memoria o cpuset. Con richiesta e limite
  da 256 MiB uguali emette una sola opzione memoria. DeepSeek via
  Claude Code Spark con `--effort xhigh` ha rivisto l’assenza di
  falsi positivi dovuti a match parziali.
- La prova della rete nominata in modalità CLI verifica il rifiuto
  al bootstrap. Un riproduttore separato verifica la divergenza sui
  riferimenti `imagePullSecrets`, che il Docker Rust attuale accetta
  senza usarli. L’inventario immagini Docker rimane scoperto.
- Per containerd la baseline Java locale ha passato 50 esecuzioni.
  La prima scheda riconcilia 11 dei 44 metodi del modulo. La suite
  unitaria Rust con `containerd-deployment-provider` ha passato
  44 prove e il crate di trasporto ne ha passate 39, con due prove
  native ignorate in ciascuna suite. I socket delle fixture usano
  un percorso temporaneo corto. Per compilare le
  definizioni gRPC è stato usato il `protoc` 3.21.12 già presente
  sul disco di lavoro.

## Verifiche del trentesimo incremento

- Docker rifiuta le nuove registrazioni con un elenco non vuoto di
  `imagePullSecrets` con HTTP 400 prima del pull. Le registrazioni con
  elenco vuoto sono ammesse. Il recupero dei cataloghi preesistenti
  conserva il valore salvato e riadotta la stessa replica.
- La regressione al confine di registrazione ha riprodotto il
  successo indesiderato prima della correzione. Dopo la correzione
  sono passate 116 prove Docker in libreria, con una prova nativa
  ignorata, e due prove del binario su loopback, ordinaria e one-shot.
- La scheda [containerd · recupero](containerd-recovery.md) classifica
  i 33 metodi rimasti. Insieme alla scheda runtime copre tutti i 44
  metodi annotati del modulo Java. Restano tracciate le equivalenze
  parziali e i casi esterni al perimetro del provider Rust.
- Per containerd sono passate 46 prove Rust in libreria, con due
  prove native ignorate nella suite ordinaria. La prova della
  configurazione verifica i nomi canonici delle variabili. La prova
  di retry CNI, rivista da DeepSeek con `--effort xhigh`, osserva
  l’identità consegnata al plugin e conserva una ricevuta estranea.
- È passato anche `product_launch_on_native_daemon` con containerd
  2.2.2, crun, CNI e l’SDK Rust originale in una fixture locale
  isolata. La prima esecuzione si è fermata al plugin bridge. La
  ripetizione ha incluso `/usr/sbin` e `/sbin` nel PATH e ha passato
  gli scenari di registrazione, adozione, rimpiazzo e pulizia.

## Verifiche del trentunesimo incremento

- Le schede offload classificano 35 metodi di dispatch, 20 di
  solver e registro delle offerte e 14 di configurazione, profili
  e readiness. Restano 98 dei 167 metodi Java del modulo da
  ricondurre alle prove Rust. La baseline Gradle Java ha passato
  174 esecuzioni senza skip.
- Le nuove prove di dispatch confrontano la stessa risposta del
  peer con e senza il marker di esito della funzione. Verificano
  anche che l’identità terminale venga dall’envelope e che un
  errore di trasporto non diventi un successo. DeepSeek con
  `--effort xhigh` ha rivisto le asserzioni sugli header. Su
  entrambi i percorsi a processo, l’header applicativo arriva e
  il campo nominato da Connection è assente.
- Nel profilo ordinario sono passate quattro prove del binario su
  loopback, due eager e due di overflow della coda. Le prove del
  solver controllano la trasformazione della griglia, il cap
  numerico e il rifiuto di flussi fissi frazionari. La prova
  seller confronta offerte aggregate e unitarie, invertendo
  l’ordine di arrivo a parità di prezzo. La revisione DeepSeek
  verifica che una scelta dipendente dall’arrivo emerga nel caso
  inverso. Il profilo pubblico ha passato 88 prove nel filtro
  offload e 38 nel filtro one-shot, con una prova che richiede
  un daemon Docker reale ancora ignorata.
- Per i profili sono passate quattro prove in libreria. La
  verifica HTTP è passata con la feature `offload-profile-api`
  e la verifica di assenza dell’endpoint è passata nel core.
- Restano separate le lacune di attribuzione one-shot, il caso
  del primo waiter con timeout breve, le metriche gateway e le
  prove complete di attivazione e transizione degli epoch.

## Verifiche del trentaduesimo incremento

- Classificati 60 ulteriori metodi offload, per un totale di 129 su
  167. Il conteggio confronta le righe delle sei schede con l’inventario
  Java e verifica che ogni metodo compaia una volta sola. Restano 38
  metodi da classificare, principalmente transizioni, operazioni logiche,
  routing differito e prove cluster.
- Le regressioni Rust esercitano finestre frazionarie contigue a distanza
  maggiore di un delta i64 in nanosecondi, il rifiuto di epoch o estremi
  non rappresentabili, i limiti di qualificazione, e la scadenza del
  solver a cavallo del wrap monotono. La griglia UTC Rust resta limitata
  al range di `jiff::Timestamp`.
- Il codec legacy mantiene una sola offerta al variare della quantità
  e verifica la dimensione relativa a parità di quantum. Il selettore
  rifiuta l’intera matrice Java di pesi ed estrazioni invalidi. DeepSeek
  con `--effort xhigh` ha rivisto il caso di competizione tra prima claim
  e riconfigurazione e il perimetro del round trip del codec. La prova
  concorrente a livello del coordinatore resta aperta.
- Nella copia Java fissata sono passate 63 esecuzioni su due run
  Gradle mirati, senza skip. Nel control plane Rust sono passate 92
  prove col filtro `offload_` e 38 col filtro `one_shot`. Quest’ultimo
  lascia ignorata la prova con daemon Docker reale. Formattazione,
  `git diff --check` e integrità degli SDK verificati.

Comandi Rust per il profilo che combina offload, forecast, P2P, il
provider container e la sync queue:

```sh
cargo test --locked --offline --no-default-features \
  --features offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue \
  -p nanofaas-control-plane --lib offload_
cargo test --locked --offline --no-default-features \
  --features offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue \
  -p nanofaas-control-plane --lib one_shot
```

## Verifiche del trentatreesimo incremento

- La [scheda finale offload](offload-transition-cluster.md) classifica
  i 38 metodi rimanenti. Tutti i 167 identificatori del modulo Java
  compaiono una volta sola nelle sette schede. Nell’ultimo gruppo
  9 casi hanno copertura equivalente al confine indicato, 9 hanno
  nuove asserzioni Rust, 17 restano parziali, 2 richiedono il cluster
  nativo e 1 riguarda i bean AOT Java.
- Le nuove asserzioni coprono la durata effettiva del piano dopo la
  fine dell’epoch, il rifiuto di peer ritirati durante la transizione,
  l’ammissione delle invocazioni tardive, il ticket del vicino con
  overflow 429, l’ordine di rilascio e crescita tra due funzioni,
  i due budget di lead e il replay della risposta testuale marcata
  sul binario reale. DeepSeek via Claude Code con `--effort xhigh`
  ha rivisto le invarianti di transizione, ownership e routing.
  Le richieste di follow-up sulle patch sono andate in timeout.
  La revisione del diff e le verifiche di esecuzione sono locali.
- Java ha passato 36 esecuzioni mirate nel task ordinario, 174 nella
  ripetizione del task completo e il contratto HTTP a processo nel
  task dedicato. I due scenari cluster Java
  richiedono Docker e un’immagine di workload. In Rust sono passate
  93 prove con il filtro `offload_`, 39 con `one_shot` e 2 nel target
  `offload_runtime_process`. Una prova nativa Docker Rust resta
  ignorata. Il test eseguibile HTTP usa un backend esterno su loopback.

Per ripetere il test del binario Rust usare lo stesso profilo Cargo del
trentaduesimo incremento con `--test offload_runtime_process` al posto
del filtro di libreria. Per la prova Java dell’artefatto locale,
nella copia fissata della baseline:

```sh
./gradlew --no-daemon --offline -PjavaVersion=25 \
  :control-plane-modules:offload:oneShotE2e \
  --tests '*RuntimeHttpArtifactE2eTest'
```

## Verifiche del trentaquattresimo incremento

- Le quattro schede P2P classificano 102 dei 149 metodi del modulo,
  senza duplicazioni. Restano 47 metodi su servizio di membership,
  trasporto dei peer, codec del cluster, messaggistica e conservazione
  degli indirizzi.
- La baseline Java dal task `p2p-discovery:test` ha passato 151
  esecuzioni senza skip. Nel binario Rust con `p2p-discovery` sono
  passate sette prove su loopback, comprese le transizioni di
  partecipazione, il gating amministrativo e la persistenza dopo
  il riavvio. Il filtro `p2p_` ha passato 142 prove. È passato anche
  il test mirato del binder per i default e gli input canonici.
- Le regressioni verificano i confini della mediana, l’isteresi e
  gli spareggi, il quinto timeout nella finestra di nove, la
  convergenza di due nodi e l’assenza di aggiornamenti con pong fuori
  range. DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  invarianti numeriche. Le prove di configurazione verificano gli
  otto stati dei flag indipendenti, l’atomicità del rifiuto, i valori
  di avvio e il salvataggio in directory inizialmente assenti.
- La prova Java sul cleanup dei temporanei è mappata allo
  [scostamento documentato](../../../tools/java-oracles/p2p-state-temp-cleanup/README.md).
  Rust rimuove i temporanei di cui possiede la scrittura.

Dalla radice del port Rust, il filtro `p2p_` include anche le prove
offload che scambiano messaggi tramite servizi P2P reali. Nove prove
Rust ignorate richiedono il classpath Java dei probe di interoperabilità.

```sh
cargo test --locked --offline --no-default-features \
  --features offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue \
  -p nanofaas-control-plane --lib p2p_
cargo test --locked --offline --no-default-features \
  --features p2p-discovery -p nanofaas-control-plane --test p2p_membership_process
```

## Verifiche del trentacinquesimo incremento

- Le sei schede P2P coprono tutti i 149 identificatori Java del modulo,
  senza duplicazioni. Rimangono 29 casi parziali e 4 da verificare.
  Il riferimento è ancora la baseline Java con 151 esecuzioni e
  nessun errore o skip.
- Il filtro Rust `p2p_` ha passato 142 prove. In un’esecuzione locale
  separata con le classpath Java, sono passate anche tutte le nove
  prove marcate `ignore` nella suite ordinaria. Tra queste ci sono
  codec applicativo su TCP, join in entrambe le direzioni, leave,
  scadenza per guasto, seed tardiva e informazioni del nodo.
- Otto prove Rust a processo sono passate. La nuova prova riavvia
  un nodo dopo un file corrotto, verifica la copia integrale del
  sorgente, l’identità generata e riusata via HTTP e l’assenza di
  riscrittura al tick ordinario del writer. La prova applicativa
  osserva una richiesta valida dopo due connessioni con frame
  troncati e il rifiuto esplicito di un peer sconosciuto. DeepSeek
  via Claude Code `--effort xhigh` ha rivisto le invarianti di
  uguaglianza dei byte, framing e lifecycle.

Per l’interoperabilità eseguire il filtro della suite Rust precedente
con `-- --ignored --test-threads=1`, JDK 25 e le classpath dei probe
[di membership](../../../tools/java-oracles/p2p-membership/README.md),
[della busta applicativa](../../../tools/java-oracles/p2p-cluster-envelope/README.md)
e [di NodeInformation](../../../tools/java-oracles/p2p-node-information/README.md).

## Verifiche del trentaseiesimo incremento

- Le schede forecasting riconciliano i 40 metodi del modulo standard
  e i 10 del modulo WASM. Gradle ha passato rispettivamente 42 e 10
  esecuzioni senza skip. La prima esecuzione WASM offline si è fermata
  sulle dipendenze GraalVM 25.6.5.1. La ripetizione ha risolto le
  dipendenze dichiarate e ha completato la suite.
- Le regressioni Rust coprono il seed EWMA al primo arrivo, il
  decadimento dopo una finestra vuota, lo smoothing 10 → 15 isolato
  per generazione, il rifiuto HTTP di documenti incompleti o con
  versione o generazione frazionaria e la disattivazione di GET e PUT.
  Il guest reale mantiene i risultati del provider nativo al cambio
  su storico caldo. Le prove verificano input invalidi, dimensioni
  massime e memoria lineare stabile. DeepSeek via Claude Code
  `--effort xhigh` ha rivisto le invarianti numeriche e della query.
- Nel profilo Rust forecasting con WASM e runtime-config sono passate
  29 prove in libreria, una per la configurazione HTTP e due a
  processo. Restano tracciate le prove concorrenti e gli scenari di
  errore del guest che le fixture di risultato non esercitano.

```sh
cargo test --locked --offline --no-default-features \
  --features runtime-config,forecasting,forecasting-wasm \
  -p nanofaas-control-plane --lib forecast
cargo test --locked --offline --no-default-features \
  --features runtime-config,forecasting,forecasting-wasm \
  -p nanofaas-control-plane --test runtime_config \
  forecasting_patches_use_the_shared_revision_and_preserve_unedited_options
cargo test --locked --offline --no-default-features \
  --features runtime-config,forecasting,forecasting-wasm \
  -p nanofaas-control-plane --test forecasting_profile
```

## Verifiche del trentasettesimo incremento

- Le schede riconciliano 21 metodi di build metadata, 46 del protocollo
  condiviso, 5 del tooling di build e 15 delle librerie di contratto.
  Le suite Java corrispondenti hanno passato 91 esecuzioni senza skip.
- Rust verifica forma e provenienza dei metadati in HTTP con e senza
  feature, inclusi i valori iniettati a compilazione. Una prova locale
  di un artefatto archiviato ha confrontato il suo SHA-256 e i valori
  dell’endpoint con il manifest dello stesso artefatto. DeepSeek via
  Claude Code `--effort xhigh` ha rivisto le asserzioni di contratto.
- Sono passate 11 prove del crate protocol, 7 del decoder HTTP offload,
  43 delle suite HTTP del control plane, 10 delle metriche di coda,
  54 di xtask e 11 fixture del gate architetturale. Le nuove fixture
  esercitano sia l’envelope corrente sia la risposta peer storica.
- Il codec P2P conserva anche le immagini identificate dal solo ID.
  La prova, rivista con DeepSeek `--effort xhigh`, riusa la fixture di
  NodeInformation e passa per il decoder di produzione. Il filtro ha
  passato 20 prove. È passata anche la prova TCP Java, eseguita
  separatamente con il classpath del probe.
  Gli inventari daemon Docker e containerd e il formato dei log del
  control plane restano aperti.
- I 52 metodi degli esempi e di warm-echo hanno passato 54 esecuzioni
  Java. Le sei prove HTTP Rust esercitano i contratti condivisi con
  fixture locali. I test degli algoritmi, dei callback prodotti dagli esempi e
  del contesto Spring restano nelle suite Java originali.

## Verifiche del trentottesimo incremento

- Il [lifecycle condiviso dei provider container](container-runtime-lifecycle.md)
  riconcilia 71 metodi Java. Gradle ha passato 77 esecuzioni senza skip,
  incluse tre prove a processo con `one-shot-workload` e l’SDK Rust originale.
- Sono passate 75 prove Rust su pool, slot one-shot, provider Docker,
  attuazione dell’epoca e readiness. La nuova prova Docker verifica la
  pausa, la sonda di stato bloccata e la riapertura vincolata alla ricevuta
  esatta. La prova di adozione esercita le sei varianti Java di tipi invalidi.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le invarianti
  dei waiter ammessi. Restano aperti i test end-to-end allo scheduler
  e la crescita concorrente delle repliche, che nel provider Docker Rust
  avviene in sequenza.
- Il controllo di sorgente ha rilevato un accesso del test del solver al
  convertitore di flusso. Il test di composizione ora è in
  `offload_epoch_input`, che usa già entrambi i moduli. Le dieci regole
  di sorgente sono passate alla ripetizione. Il profilo offload completo
  ha passato 94 prove, inclusa quella ricollocata. Il controllo Cargo ha
  verificato 2.501 profili senza dipendenze vietate.

## Verifiche del trentanovesimo incremento

- La nuova prova HTTP accoda due richieste one-shot mentre il dispatch è
  sospeso. Dopo lo shrink la sola replica superstite riceve due invii in
  ordine e il server restituisce due ID distinti. La prova usa il catalogo,
  lo scheduler e il provider di produzione con un Engine simulato e due
  endpoint di runtime su loopback.
- Invertendo l’ordine fra risposta HTTP e ricevuta fisica si riproduce
  `503 RUNTIME_HANDLER_SATURATED` sulla seconda richiesta. Il caso è
  [riproducibile con `--ignored`](container-runtime-lifecycle.md#risposta-http-precedente-alla-ricevuta-di-rilascio).
  Il corrispondente pool Java attende una ricevuta con una grazia limitata.
- Sono passate 23 esecuzioni Java delle due classi interessate, 27 prove
  Rust di lifecycle Docker, 13 prove sync-queue nel profilo senza provider
  e le dieci regole di sorgente. DeepSeek via Claude Code `--effort xhigh`
  ha analizzato l’ordinamento dei due eventi su un esempio sintetico.

## Verifiche del quarantesimo incremento

- Il riproduttore del 503 è entrato nella suite ordinaria. Entrambi gli
  ordini fra risposta HTTP e ricevuta fisica completano le richieste
  sulla replica superstite, in ordine e senza invii duplicati.
- Il provider Docker attende solo uno slot inviato il cui trasporto è
  già terminato. L’attesa riusa l’osservatore del provider, dura al più un
  secondo e rispetta i limiti già applicati a tentativo e lifetime.
  La prova al provider esercita saturazione con trasporto in corso,
  duplicato, deadline breve, grazia esaurita e invalidazione al cambio di
  epoca. Il rilascio resta vincolato alla ricevuta correlata.
- Sono passate 44 prove del provider Docker, 28 di lifecycle Docker,
  8 degli slot one-shot, 13 di sync-queue, 94 del profilo offload e le
  dieci regole di sorgente. Il workspace core e il profilo containerd
  compilano. [Evidenza e perimetro del rilascio](container-runtime-lifecycle.md#risposta-http-precedente-alla-ricevuta-di-rilascio).

## Verifiche del quarantunesimo incremento

- Il riproduttore containerd conferma il 503 prima della correzione.
  Dopo la correzione lo stesso dispatch aspetta la ricevuta e invia una
  sola richiesta HTTP al runtime su loopback. Il test di sostituzione
  verifica che un wait pendente termini anche se la nuova replica usa
  lo stesso endpoint.
- Sono passate 48 prove containerd in libreria, le due prove Docker
  sull’ordine di risposta e ricevuta e le dieci regole di sorgente. Il
  workspace core compila. Le due prove native richiedono i fixture
  isolati containerd e CNI e restano marcate `ignore`.
- L’invocazione DeepSeek via Claude Code `--effort xhigh`, con un
  esercizio sintetico, è scaduta senza risposta. Le prove e la correzione
  sono state eseguite localmente.

## Verifiche del quarantaduesimo incremento

- Il riscontro per metodo copre [Java Spring](sdk-java.md) e
  [Java Lite](sdk-java-lite.md). La baseline Java fissata ha passato 158
  e 98 esecuzioni rispettivamente, senza skip. La prima esecuzione
  offline richiedeva Hamcrest 2.1, già dichiarato nel grafo Gradle.
- I due runtime originali hanno passato i casi 200, 404, 500 e il nuovo
  201 con payload base64 e `application/octet-stream`. Il probe osserva
  la ricevuta HTTP 204 del callback reale, il tentativo 2, l’archiviazione
  e il replay senza dispatch aggiuntivo. DeepSeek, tramite Claude Code
  `--effort xhigh`, ha rivisto su un esempio sintetico il confine fra
  test interni del runtime e verifica del contratto pubblico.
- Il controllo negativo Java Lite con output `AP+B` fallisce nella nuova
  asserzione. La modalità preesistente continua a eseguire i tre casi
  originali. Le tre suite HTTP Rust di callback, header e risposta hanno
  passato 27 prove.

## Verifiche del quarantatreesimo incremento

- [Scheduler e composizione HTTP](scheduler-http-composition.md) confronta
  25 metodi dell’inventario. Sono passate 25 esecuzioni Java e 26 prove
  Rust mirate, incluse entrambe le configurazioni mono-coda e il core.
  La prova già ignorata del namespace `sync-queue` in runtime-config è
  rimasta fuori dall’esecuzione ordinaria.
- I test HTTP verificano che il profilo di ammissione resti stabile
  durante il cambio, che i chiamanti sincroni in attesa ricevano ciascuno
  il proprio esito e che polling e replay conservino l’identità della
  stessa esecuzione. Resta parziale la prova HTTP del lotto asincrono.
- DeepSeek tramite Claude Code `--effort xhigh` ha rivisto
  l’interleaving su un esercizio sintetico. Le modifiche di questo
  incremento riguardano test e documentazione. SDK invariati.

## Verifiche del quarantaquattresimo incremento

- Il [lotto asincrono](scheduler-http-composition.md) completa la prova
  HTTP di entrambi i cambi. I ticket conservano ID, stato e payload con
  un solo dispatch ciascuno.
- Le [regressioni HTTP](control-plane-http-regressions.md) coprono 23
  metodi dell’inventario e 26 esecuzioni Java. Sono passate 65
  esecuzioni Rust nei profili verificati, con la prova del namespace
  `sync-queue` ancora ignorata. Il router restituisce 409 prima di
  valutare la disponibilità della coda quando la rimozione è pendente.
- Nel test P07, Java e Rust hanno ammesso 63 richieste grandi su 100 e
  rifiutato le altre 37 per quota input. Il replay 410 non ha prodotto
  un nuovo dispatch. I contatori di proprietà sono tornati a zero.
- DeepSeek tramite Claude Code `--effort xhigh` ha riesaminato il
  conteggio delle riserve su un caso sintetico. Il comportamento
  atteso del waiter sotto saturazione è stato verificato sulla baseline
  Java. Nessuna modifica al codice di produzione o agli SDK.

## Verifiche del quarantacinquesimo incremento

- Sono passati 22 casi Java del [pool HTTP](http-pool.md) e 14 del
  [coordinatore offload](offload-dispatch.md#coordinatore-e-routing-http).
  In Rust sono passate 177 prove mirate, comprese sei prove di processo
  eseguite con un binario offload assemblato localmente. Sono passati
  anche cinque casi TLS del fixture locale eseguiti separatamente.
- I test Rust verificano il riuso dello stesso socket dopo la lettura
  integrale di una risposta d’errore, il doppio close, il replay dopo
  la scadenza del primo waiter e il rifiuto originale quando la policy
  non inoltra. La disconnessione della destinazione pianificata produce
  un 502 con un solo POST remoto anche in presenza di replay.
- Il [riproduttore one-shot](offload-dispatch.md#attribuzione-del-nodo-one-shot)
  verifica che entrambi gli header di attribuzione siano assenti nel
  port attuale. Il caso è ignorato nella suite ordinaria fino alla
  correzione. La prima richiesta a DeepSeek via Claude Code `--effort
  xhigh` è scaduta. La seconda ha restituito una revisione sintetica
  sull’attribuzione e sul replay. SDK invariati.

## Verifiche del quarantaseiesimo incremento

- Sono passate 59 esecuzioni Java da 50 metodi. I due gruppi sono
  [osservabilità e architettura](observability-architecture.md) e
  [configurazione e lifecycle](control-plane-runtime-residual.md).
- Le prove Rust verificano un cambio di strategia reale in BASIC,
  ADVANCED e SOAK, proprietari attivi visibili soltanto in SOAK,
  10.000 UUID v4 distinti e la classificazione dei marker offload.
  Sono passate 173 prove Rust e 11 fixture delle dipendenze Cargo.
  I 2.501 profili Cargo consentiti sono privi di dipendenze vietate.
  DeepSeek via Claude Code `--effort xhigh` ha esaminato la
  discriminazione fra serie assente e serie presente con valore zero.
- Una scansione testuale trova riferimenti per tutti i nomi
  dell’inventario. Per 55 voci il solo nome corrisponde a più metodi e
  va associato alla classe o al modulo. Restano da verificare i casi
  segnati come parziali o da portare. L’attribuzione one-shot e il
  namespace di configurazione dinamica `sync-queue` restano aperti.
- Quattro esecuzioni Java aggiuntive hanno riconfermato i casi di
  errore del dispatch. Il [limite del body 429](control-plane-dispatch.md#limite-del-body-di-una-risposta-di-errore)
  rivela un’incompatibilità Rust riprodotta con un test isolato.

## Verifiche del quarantasettesimo incremento

- [Il limite del body di una risposta di errore](control-plane-dispatch.md#limite-del-body-di-una-risposta-di-errore)
  conserva ora lo stato remoto e i metadati già ricevuti. Il pool
  chiude il socket prima di pubblicare l’esito. Le prove coprono
  rifiuto a lunghezza dichiarata o durante lo streaming, retry oltre
  la durata massima e 502 per body oltre limite su successo o risposta
  marcata.
- Le prove Rust distinguono body vuoto, formato binario sconosciuto,
  valori scalari JSON e assenza di encoding. Il confronto Java
  ripete cinque metodi di dispatch. DeepSeek, tramite Claude Code
  `--effort xhigh`, ha rivisto su un esempio sintetico la proprietà
  degli header e l’ordine di rilascio del socket.
- I 55 riferimenti omonimi riportano ora la classe e, quando la classe
  ricorre in più moduli, il modulo. Una riconciliazione nominale
  associa tutte le 2.676 voci alle schede. Le equivalenze parziali e
  gli scostamenti riprodotti mantengono lo stato documentato. SDK
  invariati.

## Verifiche del quarantottesimo incremento

- [L’attribuzione one-shot](offload-dispatch.md#attribuzione-del-nodo-one-shot)
  viene conservata nella risposta e nel replay tra buyer e seller.
  La prova verifica un solo dispatch per il replay e una seconda
  invocazione indipendente ammessa dallo stesso grant. Gli header
  applicativi omonimi sono esclusi dalle risposte di offload e callback.
- Sono passate dieci esecuzioni Java e 168 prove Rust, comprese sei
  prove di processo dell’offload ordinario. La composizione pubblica
  one-shot è stata compilata e le dieci regole architetturali sono
  passate. DeepSeek, via Claude Code `--effort xhigh`, ha rivisto
  l’esclusione di conferme multiple e i casi di replay.
- Le prove end-to-end Rust usano due nodi e runtime su loopback.
  Il caso di errore non marcato con prova fisica del provider e
  l’emissione dell’header sul cloud terminale restano aperti. Il
  percorso core conserva il layout degli esiti e gli SDK restano
  invariati.

## Verifiche del quarantanovesimo incremento

- I due casi Java del [cloud terminale e del seller inattivo](offload-dispatch.md#attribuzione-del-nodo-one-shot)
  sono passati. Il riproduttore Rust osservava 200 e un POST al
  worker con un grant inattivo. La regressione ora verifica 429
  con `ONE_SHOT_ADMISSION_REJECTED` senza dispatch per il grant,
  400 con `INVALID_ONE_SHOT_METADATA` per un campo nativo duplicato,
  e attribuzione `cloud` sul primo risultato e sul replay con un solo POST.
  Sono passati anche i tre casi Java di `OneShotHeaderTest`.
- Sono passate quattro prove di processo dell’offload ordinario e 89
  prove di libreria offload. Sono compilati il core senza feature e
  la composizione pubblica one-shot. La prova cloud usa un worker
  EXTERNAL su loopback. Il percorso usa lo stesso parser dei hop, la
  stessa ammissione locale e lo stesso archivio di esiti. SDK invariati.
- Il controllo architetturale ha passato 2.501 grafi di dipendenze su
  Linux x86_64, le dieci regole sorgente e le fixture. Il risultato
  sorgente riguarda le regole dichiarate, con riferimenti irrisolti
  riportati dallo scanner.
- Il secondo incarico sintetico a DeepSeek via Claude Code
  `--effort xhigh` ha restituito una bozza. Sono state verificate in
  locale le asserzioni di attribuzione, stesso ID e numero di dispatch.
  Resta da collegare e verificare la prova fisica di un errore
  non marcato proveniente da una replica gestita.

## Verifiche del cinquantesimo incremento

- Il [test degli errori da replica gestita](offload-dispatch.md#errori-da-una-replica-gestita)
  riproduceva un errore con ricevuta valida e attribuzione assente.
  Ora verifica lo stesso esito e lo stesso ID al replay. Una
  ricevuta correlata e positiva attribuisce il nodo. Il test copre
  anche ricevuta sconosciuta, incarnazione precedente, saturazione
  e arresto.
- Sono passate 125 prove del filtro Docker, 90 del filtro offload,
  24 prove HTTP core su risposta e callback e quattro prove a processo.
  Sette esecuzioni Java coprono gli errori gestiti, il replay riuscito,
  la propagazione della traccia e la continuità del routing locale. Passano i test della
  lease e del parser della ricevuta, le compilazioni core e one-shot
  pubblica e le dieci regole sorgente dichiarate.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto su un esempio
  sintetico il riuso della lease, l’isolamento del probe e la
  conservazione della risposta. Il test Rust usa Engine simulato e
  runtime su loopback. Il decoder del buyer è verificato a parte.
  SDK invariati.
- La prova eager osserva lo stesso `X-Trace-Id` HTTP del chiamante
  al worker. Due pubblicazioni consecutive confermano che un grant
  outbound sostituisce la destinazione cloud per la quota remota e
  conserva l’ammissione locale.

## Verifiche del cinquantunesimo incremento

- La [prova integrata degli errori gestiti](offload-dispatch.md#errori-da-una-replica-gestita)
  collega buyer e seller via HTTP locale. Verifica attribuzione,
  HTTP 502, 429 e 503, identità terminale correlata alla ricevuta,
  replay ed esclusione del fallback. Il seller riceve una richiesta
  e il worker un POST. La replica usa Engine Docker simulato.
- La prova a processo dell’offload ordinario confronta tutti gli
  header riservati del caso Java con quelli catturati sul filo.
  Trace e framing sono quelli emessi dal gateway. Il payload
  conserva l’input applicativo.
- Il launcher Claude Code con DeepSeek `--effort xhigh` ha rivisto
  il legame tra ID remoto, ricevuta e conteggio dei dispatch.
  I fixture condivisi vivono nel codice dei test. SDK invariati.
- Sono passati cinque casi Java, 91 prove del filtro offload, 125
  del filtro Docker e quattro prove Rust a processo. Passano le
  dieci regole sorgente dichiarate.

## Verifiche del cinquantaduesimo incremento

- Il [rifiuto nativo remoto](offload-dispatch.md#rifiuto-di-ammissione-remoto)
  riportava un motivo generico e l’ID locale anche nella risposta
  al waiter. Il porting conserva il testo originale del peer, la
  destinazione e `Retry-After` nella risposta live. L’archivio
  serve il replay con motivo, attesa, ID locale e un solo invio.
- Due waiter già collegati ricevono lo stesso errore nella
  composizione one-shot. Il replay parte mentre le due risposte
  live sono ancora detenute, esercitando le due viste della cache.
  La prova a processo copre anche il gateway ordinario.
- Sono passati tre casi Java, 91 prove offload Rust, cinque prove
  a processo, quattro prove della cache e le suite core di
  idempotenza, dispatch e callback. Passano la composizione
  pubblica e le dieci regole sorgente dichiarate. DeepSeek via
  Claude Code `--effort xhigh` ha rivisto le due viste e il confine
  del body remoto. SDK invariati.

## Verifiche del cinquantatreesimo incremento

- Il seller con planner attivo ora restituisce 429 con il motivo
  del router quando respinge un grant. Il test buyer–seller
  rimuove il grant lato seller e verifica prima risposta e
  replay. Drain, owner terminato e revisione incoerente
  restano indisponibilità del lifecycle.
- Le prove distinguono grant mancante, epoch futuro, roster
  ritirato e assenza di piano pronto. Il vicino tardivo
  conserva l’ammissione locale anche quando la readiness
  viene pubblicata tra la lettura della configurazione e
  la selezione.
- Una prova HTTP ritarda un 503 dopo DELETE e nuova
  registrazione. I contatori della generazione nuova
  continuano a riflettere soltanto i suoi risultati.
  DeepSeek via Claude Code `--effort xhigh` ha rivisto
  il confine tra il rifiuto di ammissione e l’indisponibilità.
- Sono passati 18 casi Java, 91 prove Rust offload, 125 Docker,
  cinque prove a processo e sette prove dei contatori. Passano
  core, profilo pubblico one-shot e le dieci regole sorgente
  dichiarate. SDK invariati.

## Verifiche del cinquantaquattresimo incremento

- I test [offload](offload-dispatch.md#contatori-prometheus-di-offload)
  hanno fatto emergere due serie Prometheus mancanti. Il porting ora
  espone tentativi per trigger e guasti del gateway. Il replay, il
  rifiuto della policy e un errore applicativo con envelope sono
  verificati separatamente. Le celle occupano quattro contatori per
  registrazione nei soli profili che includono l’offload.
- La suite di [lifecycle](control-plane-quota-lifecycle.md) verifica
  anche il successo remoto tardivo dopo DELETE e nuova registrazione,
  accanto al 503 tardivo. La risposta arriva al chiamante originale
  e la registrazione nuova mantiene i propri contatori. Una seconda
  prova osserva il POST in volo allo scadere dell’esecuzione, l’input
  ancora addebitato prima del drop, EOF sul peer e il timeout
  archiviato. Dopo una disconnessione del peer la suite a processo
  controlla anche l’azzeramento delle riserve di esecuzione, input
  e waiter.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto i trigger, la
  classificazione dei guasti e l’ordine delle osservazioni del
  lifecycle. I test usano fixture isolate e verificano l’EOF sul
  peer con la strumentazione TCP già presente. Passano
  nove casi Java tra gateway, pressione e lifecycle, 91 test Rust
  offload, otto test a processo e 13 test dei contatori. Il filtro
  sulla scadenza passa nove test con offload e otto con il solo
  core. Compilano core e profilo pubblico one-shot. Passano le dieci regole sorgente
  dichiarate. SDK invariati.

## Verifiche del cinquantacinquesimo incremento

- Quattro voci della [scheda quote e lifecycle](control-plane-quota-lifecycle.md)
  hanno ora una prova dedicata. L’offload su loopback verifica entrambi gli
  ordini fra risposta del peer e callback, con un solo risultato nel replay e
  un solo POST. Il 503 tardivo è osservato anche dalla metrica del gateway.
- L’aggancio dopo la scadenza lascia chiuso il canale d’avvio e il task
  termina. Il ticket preparato conserva l’addebito dei byte fino al drop.
  Un claim scaduto fa fallire la pubblicazione, libera quote e lease e
  preserva la prenotazione sostitutiva. La scheda distingue il fallimento
  reale Rust dall’eccezione iniettata dallo store Java.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le sequenze e le
  asserzioni. Passano quattro riferimenti Java, 15 test callback Rust, 11
  test di scadenza con offload, nove nel core e il test di rollback diretto.
  Passano anche le dieci regole sorgente dichiarate. I due riferimenti
  Java sulla scadenza durante la readiness di un deployment passano
  sulla baseline. La verifica congiunta resta aperta in Rust.

## Verifiche del cinquantaseiesimo incremento

- Le [prove dell’asta](offload-solver-auction.md) coprono il rifiuto
  di versioni immagine incompatibili, le generazioni locali distinte,
  la conservazione di un grant tra round e il rifiuto di uno schema
  sconosciuto a parità di contenuto. Passano tre riferimenti Java e
  15 test Rust del gruppo.
- La [prova su scadenza e readiness](control-plane-quota-lifecycle.md)
  copre gli ultimi due casi parziali della scheda. Verifica quote,
  chiusura del probe sospeso, scale-up persistito e un solo POST del
  chiamante ancora attivo. Rust ripete il GET interrotto sullo stesso
  risveglio. Passano entrambi i riferimenti Java e 31 test della
  suite lifecycle Kubernetes. Resta ignorato il riproduttore della
  [lettura di una generazione ritirata](control-plane-deployment.md#riproduzione).
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le fixture e
  le asserzioni di isolamento. Le modifiche Rust sono circoscritte ai
  test. SDK invariati.

## Verifiche del cinquantasettesimo incremento

- Le [prove del solver e delle offerte](offload-solver-auction.md)
  coprono le capacità fuori intervallo e confrontano quantità di
  traffico e richieste di sola memoria per seller nei due formati.
- Le [prove di attivazione](offload-activation-routing.md) verificano
  snapshot indipendente, finestra semiaperta, trasferimento al cloud
  senza repliche osservate e tolleranza di mezzo quantum sul forecast.
- La conferma one-shot recupera la perdita di una singola ricevuta
  con lo stesso pacchetto e la quantità ridotta. La perdita permanente
  lascia il seller impegnato e l’outbound del buyer inattivo. Resta da
  verificare la pubblicazione HTTP del piano e delle diagnostiche
  nella stessa prova con perdita della ricevuta.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le asserzioni.
  Passano 96 test Rust offload, sei esecuzioni Java di riferimento e
  dieci regole sorgente. Codice di produzione e SDK invariati.

## Verifiche del cinquantottesimo incremento

- I due casi residui della [scheda di attivazione](offload-activation-routing.md)
  hanno una prova Rust. L’handler HTTP restituisce il grant ridotto
  dopo una ricevuta persa. Con perdita permanente lascia l’outbound
  vuoto, pubblica la diagnostica e conserva il traffico residuo sul
  cloud. La ripetizione del POST non genera nuovi ACK.
- Con due funzioni e tre epoch, una replica con lavoro già inviato
  blocca la crescita dell’altra funzione. Dopo il rilascio, il
  trasferimento riesce e il log del Docker Engine simulato registra
  al massimo due container avviati simultaneamente.
- La prova ha anche riprodotto un ritardo di circa 20 secondi prima
  dell’errore di attivazione con un budget di preparazione di 2
  secondi. Il timeout di drenaggio del provider determina la durata
  in questo percorso.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le asserzioni.
  Passano 35 test Rust della suite Docker, tre esecuzioni Java di
  riferimento e dieci regole sorgente. Codice di produzione e SDK
  invariati.

## Verifiche del cinquantanovesimo incremento

- I quattro casi parziali della [scheda configurazione one-shot](offload-configuration.md)
  hanno ora copertura Rust. Le prove verificano il rifiuto HTTP dei
  valori frazionari, il congelamento delle revisioni con range calibrati,
  l’isolamento dei profili per nodo e la conservazione di risorse e round
  al variare dei budget di osservazione.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le asserzioni.
  Passano quattro metodi Java di riferimento, 99 test Rust del filtro
  `offload_`, due prove Rust mirate su configurazione e upload HTTP e
  dieci regole sorgente dichiarate. Codice di produzione e SDK invariati.

## Verifiche del sessantesimo incremento

- La [scheda temporale V1](offload-timing.md) chiude il conflitto
  HTTP su griglia fissata e, al confine dell’owner, il rifiuto
  delle candidature al limite manuale o precedenti a esso.
  La prima claim fissa la griglia anche se la preparazione fallisce
  per assenza di identità locale. Dopo drain e riapertura, il router
  restituisce 409 e il tentativo conserva lo snapshot.
- Con il clock di prova fissato all’inizio della finestra, la
  preparazione produce un evento censurato e lascia insufficienti
  i 19 campioni.
  Il ventesimo campione completo qualifica la stessa configurazione.
  Restano aperti la scadenza durante l’asta e il caso degradato.
- DeepSeek via Claude Code `--effort xhigh` ha contribuito alla scelta
  dei controlli positivi. Passano 101 test Rust del filtro `offload_`,
  i 20 riferimenti Java e dieci regole sorgente dichiarate.
  Codice di produzione e SDK invariati.

## Verifiche del sessantunesimo incremento

- La [scheda temporale V1](offload-timing.md) verifica che una
  modifica della griglia prima della prima claim automatica non
  aggiri il limite dell’ultimo epoch manuale. Un anchor che propone
  l’epoch 19 riceve 409 alla revisione corrente. L’anchor in uso
  continua a proporre l’epoch 20 e lo snapshot resta identico.
- Con un peer simulato che trattiene la risposta, l’asta V1 scade
  sul clock monotono. La risposta HTTP riporta `AUCTION_EXPIRED`
  e nessun piano, l’evento è censurato e la configurazione resta
  pubblicata. Restano aperti il conteggio dei campioni nello stesso
  scenario e la preparazione degradata.
- Passano 103 test Rust del filtro `offload_`, 23 test Docker
  one-shot, i due riferimenti Java mirati e dieci regole sorgente
  dichiarate. Codice di produzione e SDK invariati.
- Il primo incarico a DeepSeek via Claude Code `--effort xhigh`
  sulla PUT durante la preparazione manuale è scaduto. È stata
  avviata una richiesta più breve sullo stesso interleaving.

## Verifiche del sessantaduesimo incremento

- Con 19 campioni validi, la scadenza durante l’asta V1 produce
  un evento censurato e lo scheduler continua a richiedere
  20 campioni completi. Resta il caso degradato.
- Con 20 campioni validi, una PUT ricevuta durante la preparazione
  manuale resta in coda. Quando l’asta scade, Rust risponde 200 e
  passa da revisione 1 a 2. Il riferimento Java respinge la modifica
  mentre la preparazione è attiva. Il [riproduttore Rust](offload-timing.md#put-durante-una-preparazione-manuale-v1)
  verifica il contratto atteso ed è ignorato nell’esecuzione ordinaria.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto
  l’osservazione della coda, della risposta e della revisione.
  Passano 103 test Rust offload, due riferimenti Java mirati e
  dieci regole sorgente dichiarate. Il riproduttore conferma la
  divergenza quando è eseguito esplicitamente. Codice di produzione e
  SDK invariati.

## Verifiche del sessantatreesimo incremento

- La [scheda temporale V1](offload-timing.md) chiude il confronto
  sugli esiti censurati. Con una replica desiderata e 19 campioni
  precedenti, il runtime Docker simulato restituisce 503 durante
  l’osservazione della replica. L’asta locale termina con
  `DEGRADED`, l’evento è censurato e la PUT resta respinta per
  campioni insufficienti. In un’istanza indipendente una replica
  pronta produce `PREPARED`, il ventesimo campione completo e
  l’accettazione della PUT alla revisione 2.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni su replica, evento, qualificazione e revisione.
  Passano 104 test Rust offload, due riferimenti Java mirati e
  dieci regole sorgente dichiarate. Il riproduttore della PUT
  durante l’asta è ancora ignorato nella suite ordinaria.
  Eseguito esplicitamente conferma HTTP 200 e revisione 2.
  Codice di produzione e SDK invariati.

## Verifiche del sessantaquattresimo incremento

- La [scheda temporale V1](offload-timing.md) verifica che la PUT
  possa cambiare anchor e periodo prima della prima assegnazione.
  La nuova griglia produce la prima preparazione automatica.
  Dopo `PREPARED`, il router respinge entrambi i cambi con 409
  e conserva la revisione. Aggiornamento sulla stessa griglia,
  disabilitazione e riabilitazione passano dalla revisione 3 alla 6.
- Il caso Java prima della prima assegnazione è fallito nel gruppo
  mirato, mentre gli altri due riferimenti sono passati. Il timer
  può fissare la griglia fra le due chiamate della fixture.
  [Issue Java #356](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/356).
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni su finestre, evento e revisioni. Passano 105 test Rust
  offload e dieci regole sorgente dichiarate. Resta ignorato il
  riproduttore della PUT durante la preparazione manuale.
  Codice di produzione e SDK invariati.

## Verifiche del sessantacinquesimo incremento

- La [scheda temporale V1](offload-timing.md) chiude due casi sulla
  griglia fissata e sulla ripresa. Dopo disabilitazione e
  riabilitazione, l’epoch automatico 1 viene preparato e pubblicato
  con finestra e revisione 6 attese. L’epoch 0 conserva un solo
  evento. Dopo l’epoch manuale 20, la riabilitazione riceve 409
  e lascia invariata la revisione 7.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni su finestre, pubblicazione ed eventi. Passano
  105 test Rust offload, i due riferimenti Java mirati e
  dieci regole sorgente dichiarate. Resta ignorato il riproduttore
  della PUT durante la preparazione manuale.
  Codice di produzione e SDK invariati.

## Verifiche del sessantaseiesimo incremento

- La [scheda temporale V1](offload-timing.md) verifica entrambi gli
  ordini fra primo tick e PUT. Con il timer monotono sospeso, la
  modifica fra due griglie candidabili arriva prima del tick. Una
  seconda modifica ricevuta dopo l’avvio della preparazione, con il
  probe di readiness trattenuto, ottiene 409. Il primo piano attivo
  usa la revisione 3 e l’intervallo UTC della PUT accettata.
- Il riesame di DeepSeek via Claude Code `--effort xhigh`
  conferma il controllo sullo snapshot e sul piano attivo. La risposta
  409 viene osservata dopo il rilascio del probe e dimostra il
  rifiuto della modifica alla griglia fissata.
- Passano 105 test Rust offload, il riferimento Java mirato e
  dieci regole sorgente dichiarate. Resta ignorato il riproduttore
  della PUT durante la preparazione manuale. Codice di produzione
  e SDK invariati.

## Verifiche del sessantasettesimo incremento

- La [scheda temporale V1](offload-timing.md) chiude il caso della
  prima assegnazione fallita. Senza campione di clock sano, l’epoch
  automatico 0 registra un evento censurato e lo stato HTTP mostra
  che non c’è un piano attivo. Dopo la disabilitazione del timer,
  cambiare l’anchor restituisce 409 e conserva la revisione 3.
- Dopo il ripristino del clock, il router abilita la stessa griglia
  alla revisione 4 e l’epoch 1 termina con `PREPARED`.
  L’epoch 0 conserva il solo evento fallito.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni su clock, revisioni ed eventi. Passano 106 test Rust
  offload, il riferimento Java mirato e dieci regole sorgente
  dichiarate. Codice di produzione e SDK invariati.

## Verifiche del sessantottesimo incremento

- Il [riproduttore dello stop V1](offload-timing.md#stop-durante-unasta-automatica-v1)
  verifica che il comando raggiunga la coda durante l’asta. Dopo
  100 ms virtuali la richiesta al peer è ancora viva e `busy`
  resta vero. Alla scadenza Rust registra `FAILED` senza un piano
  attivo. Il riferimento Java cancella la preparazione durante
  lo stop. Il riproduttore Rust resta ignorato nella suite ordinaria.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni su coda, annullamento della richiesta ed evento.
  Passano 106 test Rust offload, due riferimenti Java mirati e
  dieci regole sorgente dichiarate. Codice di produzione e SDK
  invariati.

## Verifiche del sessantanovesimo incremento

- Il [riproduttore V1 prima dell’acquisizione degli input](offload-timing.md#stop-prima-dellacquisizione-degli-input)
  verifica che, dopo lo stop accodato e il rilascio del tick, Rust
  esegua ancora un probe Docker e registri `PREPARED`. Lo
  shutdown termina senza un piano attivo. Il punto di blocco Rust
  precede il fissaggio degli input usato dal riferimento Java.
  La prova copre il ramo senza riavvio.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni e il perimetro del confronto. Passano 106 test Rust
  offload, il riferimento Java mirato e dieci regole sorgente
  dichiarate. I tre riproduttori di divergenza restano ignorati
  nella suite ordinaria. Codice di produzione e SDK invariati.

## Verifiche del settantesimo incremento

- La [scheda dei protocolli offload](offload-epoch-protocol.md)
  chiude tre casi. Senza forecast, 512 MiB ospitano 32 repliche
  da 16 MiB e nessuna replica da 1024 MiB. A parità di carico
  fisico, i quantum condivisi 1, 0,5 e 0,001 conservano numero di
  batch, record per batch, repliche e grant in due round.
- Con quantum misti, i due peer compatibili si scambiano HELLO.
  Gli altri quattro scambi sono respinti e alla scadenza i nodi
  sono ancora alla prima barriera, senza grant né readiness.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni su coppie di peer, quantità e limiti. Passano
  109 test Rust offload, tre riferimenti Java mirati e
  dieci regole sorgente dichiarate. I tre riproduttori V1
  restano ignorati nella suite ordinaria. Codice di produzione
  e SDK invariati.

## Verifiche del settantunesimo incremento

- La [scheda dei protocolli offload](offload-epoch-protocol.md)
  verifica dieci round e finalizzazione su linea, rete completa
  e due triangoli con un nodo comune. Tutti i cinque coordinatori
  finalizzano e l’acquirente ottiene un’assegnazione.
- In una prova distinta, un solo round senza perdite finalizza.
  La perdita dell’intera fase GRANTS nel primo round o nel secondo,
  con grant non vuoti, fa scadere tutti i nodi senza readiness.
  La censura alla scadenza è già verificata dal percorso HTTP V1.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le prove
  sulle barriere e sulle topologie. Passano 111 test Rust offload,
  quattro esecuzioni Java di riferimento e dieci regole sorgente
  dichiarate. Codice di produzione e SDK invariati.

## Verifiche del settantaduesimo incremento

- La [scheda dei protocolli offload](offload-epoch-protocol.md)
  chiude due casi con servizi P2P reali su loopback. Tre nodi
  si scoprono, scambiano batch V1 e finalizzano al decimo round.
  L’acquirente riceve due grant e ciascun venditore conserva
  l’identica assegnazione.
- Una prova indipendente con due servizi finalizza l’asta con
  digest immagine comune, generazioni locali distinte e due
  domande di servizio e hash di profilo diversi. Gli hash sono
  forniti nell’input locale congelato. I nodi concordano sul grant
  con il digest e le generazioni attese.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni su appartenenza, consegna e finalizzazione.
  Passano 113 test Rust offload, due riferimenti Java mirati
  e dieci regole sorgente dichiarate. Codice di produzione e
  SDK invariati.

## Verifiche del settantatreesimo incremento

- Due casi dell’avvio logico V2 sono coperti. La rete di cinque
  iniziatori in memoria ritrasmette una proposta e una conferma
  persa, con una sola preparazione e attivazione per nodo e per
  epoch. Due servizi P2P su loopback verificano che lo stesso
  canale riceva una sola preparazione valida dopo disarm e nuovo
  arm. [Protocolli offload](offload-epoch-protocol.md)
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni e i limiti della prova con due triangoli. Passano
  114 test nella suite Rust offload, il test P2P mirato nella
  composizione nativa, due riferimenti Java e dieci regole sorgente
  dichiarate. Tre regressioni V1 già documentate restano ignorate
  nella suite ordinaria.

## Verifiche del settantaquattresimo incremento

- Il test P2P su loopback verifica i quattro rifiuti dell’avvio V2
  per sessione, incarnazione, etichette UTC e versione. Ritirare il
  canale del proprietario uscente annulla una richiesta già accodata.
  Il reinvio dello stesso pacchetto sul nuovo canale produce una
  preparazione per l’epoch atteso. [Protocolli offload](offload-epoch-protocol.md)
- Passano il riferimento Java mirato, il test P2P Rust e 123 test della
  suite offload Rust con `offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue`.
  Il test P2P passa anche in cinque ripetizioni. Le tre regressioni V1
  già note restano ignorate. Passano inoltre formattazione e dieci
  regole architetturali sul sorgente.
- Sono stati inviati due incarichi a DeepSeek via Claude Code
  `--effort xhigh`. Il primo ha emesso una richiesta di strumenti,
  il secondo è scaduto dopo 300 secondi. Codex ha scritto e verificato
  l’estensione in locale.
- Passano anche i sei riferimenti Java dei casi residui nella scheda
  dei protocolli. Restano da completare in Rust le prove su stop e
  riavvio, congelamento degli input, preparazione duplicata e clock.

## Verifiche del settantacinquesimo incremento

- Il test HTTP con Docker simulato verifica che, dopo lo shutdown
  dell’owner V1 e dopo il riavvio, un HELLO dell’epoch precedente
  trovi chiuso il canale trattenuto. Il nuovo owner prepara l’epoch 2.
  Lo shutdown Rust resta in attesa dell’asta e la preparazione
  termina con `AUCTION_EXPIRED` nel caso con peer assente. Il
  riferimento Java interrompe l’asta nello stop. Il caso resta
  parziale per la differenza di lifecycle. [Protocolli offload](offload-epoch-protocol.md)
- Passano 124 test nella suite Rust offload nativa, cinque ripetizioni
  del nuovo test e dieci regole architetturali sul sorgente. Passa
  anche il riferimento Java mirato. Le tre regressioni V1 già note
  restano ignorate nella suite ordinaria.
- L’incarico inviato a DeepSeek via Claude Code `--effort xhigh`
  è scaduto dopo 125 secondi. Codex ha scritto e verificato il test
  in locale.

## Verifiche del settantaseiesimo incremento

- I due test HTTP V2 con Docker simulato e forecast Oracle o EWMA
  verificano il congelamento singolo degli input. Il duplicato
  riceve HTTP 409 e il contatore resta a uno. La preparazione
  successiva raggiunge di nuovo il congelamento. Il contatore
  appartiene alla singola istanza di `AppState` ed è compilato
  solo nei test. [Protocolli offload](offload-epoch-protocol.md)
- DeepSeek via Claude Code `--effort xhigh` ha proposto le
  asserzioni di rifiuto e di controllo positivo. Il porting le usa
  nel fixture esistente, con misura diretta in
  `freeze_one_shot_inputs`.
- Passano 24 test Docker one-shot, 124 test della selezione
  `offload_` nativa, il riferimento Java mirato e dieci regole
  architetturali sul sorgente. Passa anche `cargo check` della
  composizione nativa senza `cfg(test)`. Le tre regressioni V1
  già note restano ignorate nella suite ordinaria.

## Verifiche del settantasettesimo incremento

- Due aste V2 fra gli stessi due nodi completano dieci round
  con ancore UTC diverse e conservano repliche, prezzi e quantità
  assegnate. Il confronto parte dagli input congelati. Nel codice
  Rust questo tratto usa `Instant` e le etichette già acquisite.
  La freschezza dei forecast, valutata prima di entrare nell’asta,
  rimane fuori dalla prova. [Protocolli offload](offload-epoch-protocol.md)
- Un’asta isolata completa dieci round dopo 20 ns di tempo già
  consumato. Alla scadenza, un’asta configurata si ferma e un nuovo
  tentativo viene respinto. La prova del solver continua a coprire
  il cambio di segno del suo contatore. Il caso HTTP rifiuta l’epoch
  successivo chiesto in una sessione diversa.
- Passano 126 test della selezione `offload_` nativa, 24 test
  Docker one-shot, i due riferimenti Java mirati e dieci regole
  architetturali sorgente. Le tre regressioni V1 già note restano
  ignorate. L’incarico inviato a DeepSeek via Claude Code
  `--effort xhigh` è scaduto dopo 125 secondi. Codex ha scritto e
  verificato le prove.

## Verifiche del settantottesimo incremento

- Il test HTTP con Docker simulato sostituisce l’incarnazione locale
  durante l’acquisizione dei peer. La preparazione precedente
  restituisce `PEER_CHANGED`, senza congelare input né installare
  un piano. La nuova incarnazione negozia e attiva lo stesso epoch.
  La prova esercita il cambio d’identità P2P con il servizio Rust
  in esecuzione. [Protocolli offload](offload-epoch-protocol.md)
- Passano 127 test della selezione `offload_` nativa, cinque
  ripetizioni del nuovo test, il riferimento Java mirato e dieci
  regole architetturali sorgente. Le tre regressioni V1 già note
  restano ignorate. DeepSeek via Claude Code `--effort xhigh`
  è scaduto dopo 125 secondi. Codex ha scritto e verificato il test.

## Verifiche del settantanovesimo incremento

- Il test HTTP con Docker simulato accoda lo shutdown mentre il
  congelamento è fermo sul lock del registro. Dopo il rilascio
  la preparazione Rust risponde `NEGOTIATED` prima del drain.
  Entrambi i riferimenti Java scartano il lavoro in corso.
  Dopo lo shutdown Rust la nuova incarnazione deve preparare di
  nuovo lo stesso epoch prima di poter pubblicare un piano.
  [Protocolli offload](offload-epoch-protocol.md) · [Operazioni offload](offload-transition-cluster.md)
- DeepSeek via Claude Code `--effort xhigh` ha proposto la
  sequenza con freeze trattenuto. Il test usa il lock esistente
  del registro e avvia il successore dopo il join del vecchio
  proprietario, come nel lifecycle Rust.
- Passano 128 test della selezione `offload_` nativa, cinque
  ripetizioni del nuovo test, due riferimenti Java e dieci regole
  architetturali sorgente. Le tre regressioni V1 già note restano
  ignorate.

## Verifiche dell’ottantesimo incremento

- I test HTTP V2 con Docker simulato verificano che route V1 e
  sessione incompatibili restituiscano 409. Etichette UTC
  spostate di un secondo restituiscono 400. Nessuno dei tre
  rifiuti avvia il congelamento degli input.
- Sullo stesso proprietario, la configurazione schedulata V1
  viene respinta per assenza di campioni di timing e la V2
  viene accettata e armata. [Operazioni offload](offload-transition-cluster.md)
- Passano 24 test Docker one-shot, 128 test della selezione
  `offload_` nativa, i due riferimenti Java mirati e dieci regole
  architetturali sorgente. Le tre regressioni V1 già note restano
  ignorate. L’incarico inviato a DeepSeek via Claude Code
  `--effort xhigh` è scaduto dopo 125 secondi. Codex ha scritto
  e verificato le asserzioni.

## Verifiche dell’ottantunesimo incremento

- Il test HTTP con Docker simulato avanza il clock monotono
  di 15 secondi fra prepare e activate e di 250 ms con la
  risposta di readiness trattenuta. Il costo operativo
  esportato include l’attesa del probe di readiness durante
  activate ed esclude il tempo prima della richiesta. Una
  seconda attivazione restituisce il risultato già pubblicato,
  con gli stessi eventi e un solo probe. Il monitor UTC resta
  senza campioni. [Operazioni offload](offload-transition-cluster.md)
- Passano 129 test offload nativi, cinque ripetizioni del
  nuovo test, il riferimento Java mirato e dieci regole
  architetturali sorgente. Le tre regressioni V1 già note
  restano ignorate. L’incarico inviato a DeepSeek via Claude
  Code `--effort xhigh` è scaduto e Codex ha scritto e
  verificato la prova.

## Verifiche dell’ottantaduesimo incremento

- Il test HTTP con Docker simulato ferma la preparazione
  dell’epoch 1 all’ingresso del freeze. La richiesta Rust per
  attivare l’epoch 0 resta pendente. L’epoch 1 fallisce con 400
  per forecast assente e l’epoch 0 si attiva senza reinviare la
  richiesta. Ripetendo activate si ottiene lo stesso esito e
  resta un solo evento `PREPARED`. Java rifiuta l’attivazione
  concorrente e la completa su retry. Il caso resta parziale.
  [Operazioni offload](offload-transition-cluster.md)
- DeepSeek via Claude Code `--effort xhigh` ha proposto la
  verifica della richiesta pendente. Il test usa il forecast
  reale del fixture e osserva il piano pubblicato prima di
  riprendere la lettura della prima risposta HTTP.
- Passano 130 test offload nativi, cinque ripetizioni del
  nuovo test, il riferimento Java mirato e dieci regole
  architetturali sorgente. Le tre regressioni V1 già note
  restano ignorate. Passano anche i due riferimenti Java
  per il prossimo gruppo sulle preparazioni V1 contigue.

## Verifiche dell’ottantatreesimo incremento

- Il test HTTP con Docker simulato prepara due finestre V1
  adiacenti da 3,0005 secondi. Dopo il primo `PREPARED` il
  client osserva il piano attivo e invia la seconda
  preparazione, accettata al primo tentativo. Il primo piano
  resta attivo dopo la seconda risposta. Il successore espone
  come inizio lo stesso istante che il primo espone come fine.
  La replica installata viene riusata. [Operazioni offload](offload-transition-cluster.md)
- Passano 131 test offload nativi, tre ripetizioni del nuovo
  test a clock reale, due riferimenti Java e dieci regole
  architetturali sorgente. Le tre regressioni V1 già note
  restano ignorate. DeepSeek via Claude Code `--effort xhigh`
  è scaduto dopo 125 secondi. Codex ha scritto e verificato la
  prova.

## Verifiche dell’ottantaquattresimo incremento

- Con tre container avviati e una replica osservata pronta,
  la preparazione V1 con Docker simulato restituisce
  `DEGRADED`, con tasso locale 1 e cloud 2. Dopo cancellazione
  e nuova registrazione nel catalogo, il routing restituisce
  `FunctionGeneration` per il nuovo identificativo. Il ritiro
  del vecchio piano non rimuove la nuova replica.
- Java svuota la vista del piano attivo dopo il cambio di
  generazione. La vista del router usata dallo stato
  amministrativo Rust restituisce ancora il piano precedente.
  Il caso resta parziale per questa differenza. [Operazioni offload](offload-transition-cluster.md)
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni su readiness e generazione. Passano 132 test
  offload nativi, cinque ripetizioni del nuovo caso, il
  riferimento Java mirato e dieci regole architetturali sorgente.
  Le tre regressioni V1 già note restano ignorate. Passano anche
  i due riferimenti Java del successivo gruppo su drain e grant.

## Verifiche dell’ottantacinquesimo incremento

- Nel test a due funzioni, una ricevuta `ACTIVE` trattiene lo
  slot occupato. Rust elimina solo la replica inattiva, ritira
  il piano e lascia chiusa l’ammissione della funzione in drain.
  La seconda funzione non cresce. Con `RELEASED` corrispondente
  il log Docker mostra il DELETE della replica occupata prima
  di create/start del successore. Il massimo fisico resta due
  container. Il riferimento Java mantiene entrambe le vecchie
  repliche quando il drain fallisce. [Operazioni offload](offload-transition-cluster.md)
- Il test di recupero parte dal lease dell’epoch 1 e passa
  direttamente all’epoch 3. La vecchia replica viene rimossa
  prima della nuova e il vecchio lease non può riaprire
  l’ammissione dopo il recupero.
- Passano 24 test Docker one-shot, 132 test della selezione
  `offload_` nativa, due riferimenti Java e dieci regole
  architetturali sorgente. Le tre regressioni V1 già note restano
  ignorate. DeepSeek via Claude Code `--effort xhigh` è scaduto
  dopo 125 secondi. Codex ha verificato le asserzioni in locale.

## Verifiche dell’ottantaseiesimo incremento

- La prova di attivazione usa due proprietari Rust, ciascuno
  con il proprio Docker simulato, e trasporto readiness in
  memoria. Il grant scende da 2 a 1. Con ACK ricevuto,
  l’acquirente assegna 2 al locale, 1 al venditore e 4 al cloud.
  Con perdita permanente delle risposte assegna 5 al cloud e
  zero al venditore. Il drain HTTP del venditore risponde
  `false` mentre resta un impegno, senza chiamate a Docker.
  [Operazioni offload](offload-transition-cluster.md)
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni sul grant, sul residuo e sul drain. Passano
  132 test offload nativi, cinque ripetizioni del caso a due
  proprietari, il riferimento Java mirato e dieci regole
  architetturali sorgente. Le tre regressioni V1 già note
  restano ignorate. Passano anche i due riferimenti Java
  sull’avvio automatico per il prossimo gruppo.

## Verifiche dell’ottantasettesimo incremento

- Il catch-up V2 dall’epoch 0 al 3 attende il drain di una replica
  Docker simulata con una ricevuta di esecuzione `ACTIVE`. Il
  prepare concorrente resta pendente e riceve 409 alla fine del
  drain perché la sessione è schedulata. L’asta, il freeze e le
  mutazioni Docker restano fermi. La ricevuta `RELEASED`
  corrispondente permette la rimozione durante lo shutdown.
  La copertura resta parziale per le differenze nella diagnostica
  amministrativa. [Operazioni offload](offload-transition-cluster.md)
- DeepSeek via Claude Code `--effort xhigh` ha proposto la
  sequenza con le ricevute e le asserzioni di isolamento. Passano
  il riferimento Java, il nuovo test Rust in tre ripetizioni,
  133 test della selezione `offload_` e dieci regole
  architetturali sorgente. Restano ignorate tre regressioni V1
  già note.

## Verifiche dell’ottantottesimo incremento

- Il riferimento Java e la nuova prova HTTP Rust verificano
  il passaggio da 20 epoch manuali a una singola attivazione
  automatica. Il test Rust rifiuta l’epoch già consumato,
  riproduce lo start identico, conserva il piano dell’epoch 19
  prima della scadenza monotona, pubblica il 20 e disarma la
  sessione. Docker è simulato in locale.
  [Operazioni offload](offload-transition-cluster.md)
- DeepSeek via Claude Code `--effort xhigh` ha suggerito
  il controllo prima della scadenza. Passano il riferimento
  Java, cinque ripetizioni Rust e la selezione `offload_`
  con 134 passati, zero falliti e tre regressioni V1 note
  ignorate. Passano anche le dieci regole architetturali
  sorgente. Restano 13 righe offload aperte nell’inventario.

## Verifiche dell’ottantanovesimo incremento

- DeepSeek via Claude Code `--effort xhigh` ha rivisto
  il test di arresto con una risposta di readiness bloccata.
  La prova Rust accoda lo shutdown prima di rilasciare la
  risposta. L’attivazione restituisce `PREPARED` e lo
  shutdown ritira il piano e rimuove la replica. Il nuovo
  proprietario rifiuta la stessa attivazione senza prepare.
  Il riferimento Java ottiene `FAILED` quando interrompe
  la validazione finale. [Operazioni offload](offload-transition-cluster.md)
- Passano il riferimento Java, due test Rust di arresto,
  tre ripetizioni del nuovo caso e la selezione `offload_`
  con 135 passati e tre regressioni V1 note ignorate.

## Verifiche del novantesimo incremento

- Il test HTTP Rust riproduce entrambe le origini del
  riferimento Java, richiesta originale e richiesta da un
  vicino con grant. Una coda piena per `f` rifiuta con
  429 e non blocca `g`. Il backend di loopback vede
  esattamente tre dispatch locali e nessun fallback cloud.
  La specifica diagnostica Java resta scoperta.
  [Operazioni offload](offload-transition-cluster.md)
- DeepSeek via Claude Code `--effort xhigh` ha rivisto
  la sequenza di saturazione e sblocco indipendente. Passano
  le due varianti Java, cinque ripetizioni Rust, dieci regole
  architetturali sorgente e la selezione `offload_` con
  136 passati e tre regressioni V1 note ignorate.

## Verifiche del novantunesimo incremento

- DeepSeek via Claude Code `--effort xhigh` ha rivisto
  l’ordinamento fra freeze, shutdown e avvio del successore V1.
  La prova Rust blocca l’acquisizione degli input, accoda lo
  shutdown e rilascia il blocco. Il vecchio tick termina con
  `PREPARED` e la replica viene rimossa prima della fine
  dello shutdown. Il nuovo proprietario prepara l’epoch 1
  sulla stessa griglia con un campione di clock aggiornato.
  Il riferimento Java annulla il vecchio tick. Il riproduttore
  V1 ignorato fallisce ancora come previsto se eseguito
  esplicitamente. [Timing V1](offload-timing.md)
- DeepSeek ha rivisto anche la prova al confine dell’hash.
  Rust restituisce `UnsupportedShape` per l’array annidato
  del riferimento Java in entrambi gli ordini delle chiavi.
  L’oracolo dei sei payload effettivi delle ricette resta
  verde. [Routing offload](offload-transition-cluster.md)
- Passano i due riferimenti Java mirati, tre ripetizioni del
  nuovo test Rust V1 e la selezione `offload_` con 138
  passati, zero falliti e tre regressioni V1 note ignorate.
  La suite completa della libreria control plane con
  `offload,container-deployment-provider,forecasting,p2p-discovery,sync-queue`
  conta 1.522 passati, zero falliti e 15 ignorati. Passano
  anche le dieci regole architetturali sorgente.

## Verifiche del novantaduesimo incremento

- Il budget di tre retry consente il successo al quarto
  tentativo. La prova passa nel core e con le code. Con
  una coda piena dopo il primo retry riuscito ad arrivare
  al backend, resta archiviato l’errore del secondo
  tentativo. Il controllo a coda libera esegue il terzo.
  [Retry](control-plane-retry.md)
- Lo scrape Prometheus verifica sei combinazioni di
  percorso ed esito, due campioni caldi cumulativi e
  nessuna serie del nome rimosso anche dopo la risposta
  tardiva. Il test di capacità verifica cento letture
  senza ricreazione delle metriche e uno snapshot
  precedente ancora leggibile dopo la sostituzione.
  [Metriche](control-plane-metrics-rate.md)
- DeepSeek ha rivisto le prove via Claude Code
  `--effort xhigh`. Passano otto riferimenti Java mirati,
  29 esecuzioni Rust di retry e callback nel core e 38
  nel profilo `async-queue,sync-queue`, inclusi i timer.
  Passano anche otto test del registro metriche e dieci
  regole architetturali sorgente. Entrambi i nuovi casi
  concorrenti passano in tre ripetizioni locali.

## Verifiche del novantatreesimo incremento

- Le quote dei waiter si applicano allo stesso modo
  al dispatch diretto, alla coda per funzione e al
  gateway sync. I rifiuti HTTP 429 lasciano invariato
  lo snapshot e le invocazioni ammesse si concludono.
- Due generazioni omonime usano backend distinti. La gara
  tra disconnessione TCP e risposta della vecchia generazione
  conserva l’esito vecchio e lascia intatto il nuovo waiter
  anche dopo due callback tardivi.
- Gli ordini di completamento e scadenza, compreso
  il lancio concorrente, selezionano una sola risposta
  per waiter e archivio. Il test usa una sweep esplicita
  a scadenza calcolata dall’orologio monotono.
  [Lifecycle dei waiter](control-plane-waiter-lifecycle.md)
- DeepSeek ha rivisto le prove via Claude Code
  `--effort xhigh`. Passano quattro riferimenti Java,
  26 test lifecycle Rust nel core, 28 con le code e 34
  test dello store. Ciascuna gara passa anche in cinque
  ripetizioni mirate. Passano dieci regole architetturali
  sorgente.

## Verifiche del novantaquattresimo incremento

- La coda per funzione piena rifiuta con 429 una richiesta
  sincrona con chiave e ripristina lo snapshot di proprietà.
  Il ticket già accettato conclude e la stessa chiave è
  nuovamente utilizzabile. Un caller interrotto sul claim
  pendente lascia intatte le riserve del titolare. Annullando
  il titolare sospeso dal fixture, un altro chiamante
  riusa la chiave e produce un solo dispatch.
  [Lifecycle dei waiter](control-plane-waiter-lifecycle.md)
- La scadenza amministrativa rimuove il record dopo
  l’acquisizione dello slot. Il task di dispatch restituisce
  lo slot senza connettersi al backend e conserva l’esito
  archiviato. Il rifiuto dopo un primo retry ammesso era
  già coperto dalla prova della coda piena, rieseguita qui.
  [Completamento](control-plane-completion.md)
- DeepSeek ha rivisto le prove via Claude Code
  `--effort xhigh`. Passano cinque riferimenti Java,
  29 test lifecycle Rust con le code e 36 test dello
  store core. Ognuna delle tre prove nuove passa in tre
  ripetizioni mirate. Passano dieci regole architetturali
  sorgente.

## Verifiche del novantacinquesimo incremento

- Le prove di scadenza con trasporto attivo ora inviano
  due callback di successo tardivi. L’esito resta
  `EXECUTION_EXPIRED` con un solo campione end-to-end da
  30 s, nessun campione di servizio o attesa e zero
  successi. Il rifiuto del retry lascia un solo POST
  fallito e un solo campione end-to-end.
- Il 503 applicativo offload e la chiusura del trasporto
  remoto non incrementano i retry e restano terminali
  anche quando la capacità locale è disponibile per il
  caso di guasto. Rust espone il guasto come 502
  `OFFLOAD_FAILED`; Java usa un future eccezionale.
  [Conclusione delle invocazioni](control-plane-completion.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano sei riferimenti Java, 12 test Rust di scadenza,
  11 dei contatori e 8 delle route offload. Le due prove
  mirate sui timer passano in tre ripetizioni. La suite
  unitaria Rust con `ordinary-offload-preview,forecasting,offload-profile-api,async-queue,sync-queue`
  conta 1.524 passati, zero falliti e 14 ignorati. Passano
  dieci regole architetturali sorgente.

## Verifiche del novantaseiesimo incremento

- La nuova prova usa lo scheduler reale con un backoff
  configurato di 4 s. Verifica una sola pubblicazione
  ritardata oppure, a coda chiusa, il 503 originale con
  una sola conclusione e contatori stabili. Java inietta
  un’eccezione; Rust restituisce un rifiuto tipizzato.
- Due prove Rust già presenti consegnano un callback
  senza numero mentre lo scheduler pubblica il tentativo 2.
  Verificano che il record sia accessibile in quel punto
  e che risponda il tentativo corrente. Java usa un secondo
  thread per la prova del monitor. Il test HTTP Rust
  verifica inoltre il successo di un callback senza numero.
  [Conclusione delle invocazioni](control-plane-completion.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano 15 test Java di riferimento, 16 test Rust del
  gruppo retry, entrambi i test di rientro nello scheduler
  e il test d’integrazione HTTP. La nuova prova passa in
  cinque ripetizioni. Il profilo unitario Rust
  `ordinary-offload-preview,forecasting,offload-profile-api,async-queue,sync-queue`
  conta 1.525 passati, zero falliti e 14 ignorati. Passano
  dieci regole architetturali sorgente.
- La prova binaria del risveglio usa un server HTTP
  Kubernetes locale. Un PUT a una replica riceve 403
  e l’invocazione termina senza dispatch con i contatori
  di risveglio a zero. La richiesta successiva invia un
  nuovo PUT e raggiunge il backend solo dopo la readiness.
  La revisione DeepSeek ha portato a controllare entrambi
  i PUT e l’assenza di dispatch prima della readiness.
  Passano il riferimento Java, le otto prove Kubernetes
  Rust con lo scale-to-zero esplicito, poi le sette prove
  ordinarie e tre ripetizioni del test rafforzato.
  [Risveglio delle repliche](control-plane-wake-up.md)

## Verifiche del novantasettesimo incremento

- INTERNAL e HPA a target uno attendono la prima
  readiness anche se l’EndpointSlice annuncia già il pod.
  Durante la seconda lettura sospesa il backend non viene
  invocato. Dopo la readiness due invocazioni raggiungono
  il backend con due sole letture del Deployment, nessuna
  richiesta a `/scale` e contatori di risveglio a zero.
- Con Kubernetes abilitato, LOCAL ed EXTERNAL a minimo
  zero rispondono senza I/O Kubernetes. La matrice Java
  resta parziale per HPA a minimo zero e INTERNAL a minimo
  uno consultati direttamente senza `onRegister`.
- Dopo la rimozione di un deployment ancora non pronto,
  l’invocazione risponde 404 con corpo vuoto e il provider
  non riceve nuove richieste. Rust lo verifica al router;
  Java prova la consultazione diretta del gate.
  [Risveglio delle repliche](control-plane-wake-up.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano nove invocazioni Java di riferimento, undici
  prove Kubernetes Rust con lo scale-to-zero incluso e
  dieci controlli architetturali sorgente. Ognuna delle
  tre prove nuove passa in tre ripetizioni mirate.

## Verifiche del novantottesimo incremento

- Dopo un risveglio da zero, 2.000 invocazioni sequenziali
  raggiungono il backend senza nuove richieste al Deployment
  o a `/scale`. I contatori di risveglio restano a zero ai
  campioni ogni 100 chiamate.
- Tre esecuzioni della prova con 100 chiamanti riproducono
  l’errore Rust `DEPLOYMENT_WAKE_UP_TARGET_UNAVAILABLE`
  prima del rilascio del probe, con profilo DIRECT. Il
  test resta eseguibile fuori dalla suite ordinaria.
  Il riferimento Java verifica invece l’esito positivo
  per tutti i follower. Le prove Rust a due chiamanti
  continuano a passare.
  [Riproduzione della raffica](control-plane-wake-up.md#raffica-durante-la-readiness)
- Passano due riferimenti Java, undici prove Rust ordinarie
  con due ignorate e dieci regole architetturali sorgente.
  La prova warm passa in tre ripetizioni aggiuntive.
  Revisione con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del novantanovesimo incremento

- Un’invocazione in risveglio riceve una lettura obsoleta
  dopo che il PUT manuale del control plane ha scritto
  e persistito tre repliche. L’invocazione riesce e non
  aggiunge richieste di scala. Java sincronizza la corsa
  dopo la lettura; Rust trattiene la risposta della lettura.
- Un target dieci osservato solo su Kubernetes riproduce
  un tentativo Rust di scrivere una replica. La fixture
  rifiuta il PUT, e il riferimento Java attende senza quella
  scrittura. La prova resta eseguibile fuori dalla suite
  ordinaria. [Riproduzione del target del provider](control-plane-wake-up.md#target-più-alto-osservato-soltanto-su-kubernetes)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre riferimenti Java, dodici prove Rust ordinarie
  con tre ignorate e dieci regole architetturali sorgente.
  La prova della scrittura manuale passa in tre ripetizioni.
  La prova del target del provider riproduce il PUT a uno
  in tre esecuzioni su tre.

## Verifiche del centesimo incremento

- DELETE ritira la protezione del risveglio a GET
  sospeso. Una nuova registrazione con lo stesso nome
  completa il dispatch prima che la fixture rilasci la
  risposta positiva originale. La vecchia invocazione
  fallisce, il backend vede un solo POST e il catalogo
  conserva esclusivamente la sostituzione.
- SIGTERM chiude il socket Kubernetes sospeso prima
  della chiusura della fixture. Il binario esce
  regolarmente senza scalare o invocare il backend.
  Il test osserva l’interruzione del chiamante HTTP;
  Java osserva una conclusione esplicita sul future
  e l’ordine di ritiro dei timer del gate.
  [Risveglio delle repliche](control-plane-wake-up.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre riferimenti Java e quattordici prove Rust
  ordinarie con tre ignorate. Ognuna delle due prove
  nuove passa in tre ripetizioni mirate.

## Verifiche del centunesimo incremento

- Il budget di risveglio scade con un PUT di scale-up
  già ricevuto dal server Kubernetes locale. Rust
  archivia il timeout e rilascia il waiter; il catalogo
  mantiene la mutazione in corso fino alla risposta.
  Il nuovo target pronto è una replica e la chiamata
  successiva raggiunge il backend con un unico PUT
  complessivo. Il timeout archiviato rimane identico
  dopo la mutazione e dopo la seconda invocazione.
  Java ritarda il lavoro prima di qualunque accesso
  al provider e ispeziona il timer dell’executor.
  [Risveglio delle repliche](control-plane-wake-up.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano il riferimento Java, quindici prove Rust
  ordinarie con tre ignorate e dieci regole architetturali
  sorgente. Il nuovo test passa in tre ripetizioni mirate.

## Verifiche del centoduesimo incremento

- Il GET della generazione rimossa restituisce readiness
  positiva dopo la nuova registrazione con target zero.
  La vecchia invocazione riceve
  `DEPLOYMENT_WAKE_UP_TARGET_UNAVAILABLE` e la
  sostituzione resta a zero su disco. La sua prima
  invocazione emette l’unico PUT a una replica e raggiunge
  il backend dopo la readiness. Java blocca il lookup;
  Rust sospende la prima lettura del provider dopo aver
  acquisito specifica e generazione sotto lo stesso lock.
  [Risveglio delle repliche](control-plane-wake-up.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre esecuzioni Java di riferimento, sedici prove
  Rust ordinarie con tre ignorate e dieci regole
  architetturali sorgente. Il nuovo test passa in tre
  ripetizioni mirate.

## Verifiche del centotreesimo incremento

- GET repliche con Kubernetes che non invia intestazioni
  HTTP. Rust restituisce 500 dopo undici tentativi e libera
  i socket. Una lettura successiva restituisce nuovamente
  lo stato. La prova misura un intervallo da 110 a 140 s
  di tempo simulato, mentre la deadline complessiva
  dello snapshot Java è 5 s di default.
  [Timeout del GET repliche](control-plane-deployment.md#provider-che-non-invia-intestazioni)
- Rieseguita la regressione già nota della generazione
  ritirata. Il vecchio GET Rust restituisce ancora 200
  con nove repliche desiderate della vecchia registrazione.
- Passano due riferimenti Java, trentadue prove Rust di
  lifecycle con una ignorata e dieci regole architetturali
  sorgente. La nuova prova passa in tre ripetizioni
  mirate. Revisione con DeepSeek via Claude Code
  `--effort xhigh`.

## Verifiche del centoquattresimo incremento

- Con il primo GET del Deployment sospeso, 200
  variazioni del target invalidano la readiness. Le
  nuove letture di readiness restano in attesa finché
  sono cancellate dalla prova. Il provider riceve
  solo il GET iniziale e i GET di verifica delle
  scritture, scarta l’osservazione obsoleta e legge
  ancora su richiesta. Java misura anche la coda
  dell’executor periodico e le richieste da esso rifiutate.
- Il provider legge e rimuove mille nomi distinti.
  Due rimozioni per nome lasciano vuoto l’indice e
  rilasciano il record osservato.
  [Catalogo dei deployment](control-plane-deployment.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano due riferimenti Java, 57 test Rust del provider
  con uno ignorato e dieci regole architetturali sorgente.
  Le due prove passano in tre ripetizioni mirate ciascuna.

## Verifiche del centocinquesimo incremento

- Una lettura di gestione sovrapposta a un GET di
  readiness già avviato condivide il risultato e non
  apre un secondo GET. Se scade il chiamante che
  possiede la lettura, il socket si chiude e il
  chiamante ancora in attesa esegue un nuovo GET.
  Java verifica invece la precedenza su una lettura
  periodica ancora accodata.
  [Catalogo dei deployment](control-plane-deployment.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano i 26 test Java di `ReplicaStatusSnapshotTest`,
  58 prove Rust del provider con una ignorata e dieci
  regole architetturali sorgente. I due esiti della
  nuova prova passano in tre ripetizioni mirate.

## Verifiche del centoseiesimo incremento

- Con orologio controllato, la readiness Rust riusa
  l’osservazione positiva senza GET prima dei 5 s.
  A 5 s interroga Kubernetes e, se il GET riceve 403,
  può riusare l’ultimo esito positivo fino al limite
  dei 20 s. A 20 s esatti anche una conferma già
  ottenuta non può essere usata. Il primo GET
  positivo successivo ripristina la readiness.
  Java verifica la regola di scadenza con un TTL
  configurato di 1 s e distingue tre stati sulla
  cache periodica.
  [Catalogo dei deployment](control-plane-deployment.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano quattro riferimenti Java, 59 test Rust
  del provider con uno ignorato e dieci regole
  architetturali sorgente. La nuova prova passa
  in cinque ripetizioni mirate.

## Verifiche del centosettesimo incremento

- Lo scrape Rust durante e dopo il risveglio contiene
  un solo campione senza etichette per ciascuna delle
  tre gauge globali, con tipo e nomi esatti. Il core
  senza provider gestito omette le tre serie. Le
  metriche della cache Java appartengono al suo executor
  periodico. L’audit ha trovato il nome Java della gauge
  d’età nel meter, nel test e in dati storici, senza
  consumer eseguibili nei repository versionati.
  [Metriche di snapshot e risveglio](control-plane-deployment.md#metriche-di-snapshot-e-risveglio)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano due riferimenti Java, sedici prove Kubernetes
  Rust con tre ignorate, sei prove di osservabilità core
  e dieci regole architetturali sorgente. Lo scrape del
  risveglio passa in tre ripetizioni mirate.

## Verifiche del centottesimo incremento

- La registrazione Kubernetes risponde 201 con modalità
  richiesta ed effettiva DEPLOYMENT, backend k8s e
  oggetti coerenti con il catalogo persistito. Una
  replica scoperta tramite EndpointSlice riceve il POST.
  Java restituisce l’URL del Service nel risultato del
  provider; Rust risolve la destinazione al dispatch.
- Una composizione Kubernetes recupera un record
  marcato containerd senza riassegnarlo. Il record non
  compare nelle liste e le route di lettura, scala,
  modifica, invocazione e rimozione lo rifiutano.
  Nessuna richiesta arriva a Kubernetes e il catalogo
  resta identico byte per byte.
- Il confronto storico sul fallback è superato da Java #387.
  Senza provider entrambi i core rispondono 503 con e senza endpoint.
  [Selezione del provider](control-plane-deployment.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano 13 riferimenti Java, 32 prove Rust gestite con
  una ignorata, 40 casi della fixture core e dieci regole
  architetturali sorgente. Entrambe le prove ampliate
  passano in tre ripetizioni mirate.

## Verifiche del centonovesimo incremento

- Un PUT di risveglio resta sospeso su Kubernetes.
  Rust accetta il DELETE nel catalogo dietro il PUT e
  conserva nel frattempo la generazione attiva. Una
  nuova invocazione è ammessa e raggiunge il proprio
  timeout. Quando il PUT termina e inizia la pulizia
  del provider, le nuove invocazioni ricevono 404 e
  i contatori di risveglio sono a zero. Il DELETE
  restituisce 204 e il catalogo resta vuoto.
- Il riferimento Java ritira la protezione del
  risveglio durante il callback sospeso, al confine
  del coordinatore. La prova non osserva l’ordine
  della route DELETE Java.
  [Catalogo dei deployment](control-plane-deployment.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano il riferimento Java, 33 prove ordinarie Rust
  con una ignorata e dieci regole architetturali sorgente.
  La nuova prova passa in tre ripetizioni mirate.

## Verifiche del centodecimo incremento

- Uno scale-to-zero sospeso in Kubernetes mantiene
  il controllo della scrittura. Il catalogo accetta il
  risveglio ma lo esegue soltanto dopo il PUT a zero.
  La sequenza sul provider è 0 → 1 e il catalogo
  conserva una replica. Durante il PUT a zero,
  un’invocazione con profilo DIRECT riceve 429.
- Prima della conferma di readiness, il catalogo
  respinge un campione precedente allo scale-down.
  Dopo la conferma, il backend riceve un solo POST.
  Il riferimento Java verifica l’ordine dei callback
  del coordinatore. La prova Rust non ripresenta il
  campione dopo il completamento della readiness.
  [Catalogo dei deployment](control-plane-deployment.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano il riferimento Java, 34 prove ordinarie Rust
  con una ignorata e dieci regole architetturali sorgente.
  La nuova prova passa in tre ripetizioni mirate dopo
  l’isolamento dell’indirizzo loopback della fixture.

## Verifiche del centoundicesimo incremento

- Due invocazioni condividono la stessa transizione
  di risveglio. La prima scadenza chiude il proprio
  socket e lascia protetta la seconda invocazione.
  La seconda scadenza chiude il GET subentrato, azzera
  i waiter e rilascia l’input. Una terza invocazione
  esegue un nuovo GET e raggiunge il backend con
  un solo PUT di scala complessivo.
- Le prove dei contatori confermano anche che il
  rilascio del vecchio waiter non debita la generazione
  sostitutiva. Java espone timer espliciti del
  coordinatore, mentre il nuovo test Rust osserva
  deadline e risorse delle singole invocazioni.
  [Catalogo dei deployment](control-plane-deployment.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre riferimenti Java, 35 prove ordinarie Rust
  con una ignorata, due prove dei contatori e dieci
  regole architetturali sorgente. La nuova prova passa
  in tre ripetizioni mirate.

## Verifiche del centododicesimo incremento

- Il GET Kubernetes avviato prima del DELETE termina dopo la rimozione.
  Il provider rilascia il vecchio record senza ripristinarlo e, se
  esiste una nuova registrazione con lo stesso nome, conserva la
  sua osservazione. Il cambio di backend nello stesso processo
  resta specifico del riferimento Java.
  [Catalogo dei deployment](control-plane-deployment.md)
- Rieseguito a parte il riproduttore HTTP dell’issue #4. Il GET
  avviato sulla registrazione rimossa restituisce ancora 200 con
  nove repliche desiderate. La nuova registrazione restituisce una
  replica desiderata.
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano due riferimenti Java, 63 test Rust Kubernetes con un test
  ignorato e dieci regole architetturali sorgente. Il nuovo test
  passa anche in tre ripetizioni isolate.

## Verifiche del centotredicesimo incremento

- Lo shutdown Kubernetes libera i record di due funzioni, chiude il
  watch e impedisce il dispatch dalle lease già detenute. Una copia
  esterna dello stesso client conclude il GET sospeso e può avviarne un
  altro dopo il rilascio del provider. Gli executor e le code dello
  snapshot appartengono al modello Java.
  [Catalogo dei deployment](control-plane-deployment.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano due riferimenti Java, 64 test Rust Kubernetes con un test
  ignorato e dieci regole architetturali sorgente. La prova del GET
  esterno passa anche in tre ripetizioni isolate.

## Verifiche del centoquattordicesimo incremento

- Il GET del binario Rust espone modalità richiesta DEPLOYMENT,
  modalità effettiva EXTERNAL, endpoint effettivo e motivo di degrado
  letti dal catalogo. Il test forza una riscrittura con una registrazione
  indipendente e ripete il GET dopo il riavvio.
- Il POST Kubernetes con profilo ADAPTIVE_PER_POD risponde 201,
  crea un Deployment sulla fixture e conserva i parametri del
  profilo nella risposta e nel catalogo. La registrazione senza
  provider restituiva 501 nel primo porting. Dopo Java #387 il
  core Rust restituisce 503 anche con un URL esplicito.
  [Matrice HTTP](control-plane-api.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre riferimenti Java, 28 test Rust core con tre ignorati,
  65 test del profilo Kubernetes con due ignorati e dieci regole
  architetturali sorgente.

## Verifiche del centoquindicesimo incremento

- Le registrazioni HTTP LOCAL con Docker e containerd configurati
  rispondono 201 senza richieste al runtime. I controlli gestiti
  raggiungono rispettivamente il pull Docker e il probe sul socket
  containerd. Entrambi i controlli usano fixture locali.
- Il probe di disponibilità containerd con chiusura del socket produce
  500 `INTERNAL_ERROR` e la funzione fallita non viene salvata. I
  riferimenti Java verificano separatamente che il probe escluda il
  provider, che il resolver senza candidati sollevi un errore e che
  il controller lo mappi a 503 `SERVICE_UNAVAILABLE`.
  [Matrice HTTP](control-plane-api.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano i due test Rust mirati e cinque riferimenti Java.
  Il riproduttore Rust usa il filtro
  `--features containerd-backend,container-deployment-provider --lib local_http_registration`.
  La suite unitaria del profilo combinato passa con 1.424 test e
  14 ignorati. Passano anche dieci regole architetturali sorgente.

## Verifiche del centosedicesimo incremento

- Docker riceve un errore HTTP sul pull oppure un errore nel flusso
  con status 200. La registrazione Rust risponde 500 `INTERNAL_ERROR`,
  senza creare container o scrivere il catalogo. Dopo il recupero
  della fixture, la ripetizione della stessa registrazione risponde 201.
  [Adattatori Docker](docker-adapters.md)
- La fixture gRPC containerd risponde a Version e rifiuta il Transfer
  per l’immagine richiesta. Rust risponde 500 `INTERNAL_ERROR` senza
  lasciare record, stato degli attempt o ricevute CNI. Una successiva
  registrazione LOCAL riutilizza il nome. Java mappa entrambi i
  fallimenti di pull a 503 `IMAGE_REGISTRY_UNAVAILABLE`.
  [Recupero containerd](containerd-recovery.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano entrambi i riferimenti Java. Il riproduttore Rust usa i
  filtri `docker_pull_failure_rolls_back_http` e
  `containerd_transfer_failure_leaves` con
  `--features containerd-backend,container-deployment-provider --lib`.
  Nel profilo combinato passano 1.426 test unitari Rust, con
  14 ignorati, e dieci regole architetturali sorgente.

## Verifiche del centodiciassettesimo incremento

- Il DELETE containerd riceve UNAVAILABLE sul Get della replica
  registrata e risponde 409 `FUNCTION_REMOVAL_PENDING`. Il catalogo
  conserva l’identità esatta e l’intento Cleanup anche dopo il riavvio.
  Il nuovo DELETE verifica lo stesso ID, osserva l’assenza delle
  risorse e risponde 204. Il test copre l’esito della lista fallita
  in Java mediante il GET per identità usato da Rust.
  [Recupero containerd](containerd-recovery.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano il riferimento Java e i tre test Rust mirati con fixture Unix.
  Nel profilo combinato passano 1.427 test unitari Rust, con
  14 ignorati, e dieci regole architetturali sorgente.

## Verifiche del centodiciottesimo incremento

- Il test containerd sospende il DELETE durante il Get gRPC. Il
  coordinatore ammette una PUT a tre repliche mentre il DELETE è
  ancora in corso. Quando il Get fallisce, la PUT risponde 409
  `FUNCTION_REMOVAL_PENDING` senza altre RPC né modifiche ai dati
  del catalogo. Java verifica che una chiamata diretta al provider
  termini senza creare repliche.
  [Recupero containerd](containerd-recovery.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano il riferimento Java e i tre test Rust mirati con fixture Unix.
  Nel profilo combinato passano 1.427 test unitari Rust, con
  14 ignorati, e dieci regole architetturali sorgente.

## Verifiche del centodiciannovesimo incremento

- Con il solo snapshot residuo, il DELETE containerd risponde 409
  se il token di ownership nella risposta Stat è estraneo.
  Lo snapshot e l’intento Cleanup restano presenti. Quando Stat
  restituisce il token registrato, il retry rimuove una volta sola
  la chiave esatta dello snapshot e risponde 204.
  [Recupero containerd](containerd-recovery.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano il riferimento Java e i quattro test Rust mirati con fixture Unix.
  Nel profilo combinato passano 1.428 test unitari Rust, con
  14 ignorati, e dieci regole architetturali sorgente.

## Verifiche del centoventesimo incremento

- Il DELETE containerd rimuove lo snapshot della funzione richiesta
  anche se un’altra funzione ha un container presente con un token
  diverso da quello registrato. Le identità sono distinte. Durante
  il DELETE il daemon non riceve RPC per il container estraneo.
  Il relativo record in catalogo resta identico e il client continua
  a osservare lo stesso conflitto di proprietà dopo il DELETE.
  [Recupero containerd](containerd-recovery.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano il riferimento Java e i quattro test Rust mirati con fixture Unix.
  Nel profilo combinato passano 1.428 test unitari Rust, con
  14 ignorati, e dieci regole architetturali sorgente.

## Verifiche del centoventunesimo incremento

- Il DELETE containerd indirizzato al record con token estraneo
  risponde 409 `FUNCTION_REMOVAL_PENDING`. Il daemon riceve solo
  Version e Containers/Get per l'ID salvato. Il container resta
  presente e il contenuto del catalogo resta identico. Il riferimento
  Java esercita il rifiuto tramite l'adattatore.
  [Recupero containerd](containerd-recovery.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano il riferimento Java, quattro test Rust mirati con fixture Unix,
  1.428 test unitari Rust nel profilo combinato con 14 ignorati e dieci
  regole architetturali sorgente.

## Verifiche del centoventiduesimo incremento

- Wasmi rifiuta trap, status del guest non zero, NaN e infinito.
  Lo stesso guest serve una chiamata valida prima e dopo l’errore.
  Moduli sintatticamente validi vengono respinti anche per ABI,
  buffer o esportazione forecast incompatibili.
- Quattro thread eseguono quaranta previsioni distinte sullo
  stesso servizio Holt WASM e verificano l’isolamento dei risultati.
  [Forecasting WASM](forecasting-wasm.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre riferimenti Java.
  Nel profilo `forecasting,forecasting-wasm,runtime-config` passano
  32 test mirati Rust e dieci regole architetturali sorgente.

## Verifiche del centoventitreesimo incremento

- Il servizio Holt WASM restituisce MISSING per storico vuoto, nodo
  o generazione diversa e trap del guest. Il marcatore scritto prima
  della trap conferma l’esecuzione. La revisione resta disponibile
  e il tasso e il timestamp sono assenti.
- Una previsione ferma sul lock dello store lascia completare un
  arrivo concorrente e usa la revisione già acquisita. La query su
  storico inattivo riproduce anche STALE con tasso zero.
  [Forecasting WASM](forecasting-wasm.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano quattro riferimenti Java e 35 test Rust mirati.
  Passano anche dieci regole architetturali sorgente.

## Verifiche del centoventiquattresimo incremento

- Holt WASM riproduce i 100 casi deterministici del riferimento
  Java. L’oracolo rigenerato coincide byte per byte con il TSV:
  300 campioni Java, più il confronto di 206.939 passi con Holt
  nativo Rust.
- Il servizio WASM conferma la media ponderata per le frazioni di
  intervallo e riusa il valore dell’ultimo dei 4096 passi fino a
  un orizzonte di 9000 secondi.
  [Forecasting WASM](forecasting-wasm.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano entrambi i riferimenti Java.
  Passano anche 37 test Rust mirati e dieci regole architetturali sorgente.

## Verifiche del centoventicinquesimo incremento

- Con il modulo WASM compilato, l’avvio del control plane con forecasting
  disabilitato registra zero tentativi di costruire il guest sul thread
  di avvio. Con la stessa configurazione e forecasting abilitato ne
  registra uno. Il contatore è riservato ai test.
  [Forecasting WASM](forecasting-wasm.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano quattro riferimenti Java su avvio, commutazione, packaging
  ed esecuzione del guest. Passano 38 test Rust mirati, due test
  del binario con il profilo completo e dieci regole architetturali sorgente.

## Verifiche del centoventiseiesimo incremento

- Il polling delle informazioni P2P invia al massimo quattro richieste
  contemporanee. Dodici peer vengono serviti una volta ciascuno anche
  quando il giro attraversa il tick seguente. La prova usa il clock
  virtuale e la coda di ammissione e correlazione applicativa.
  [Informazioni dei nodi](p2p-node-information.md)
- Con intervallo di ping da 50 ms e timeout del peer lento da 300 ms,
  il peer veloce viene raggiunto in quattro giri distinti. I tick
  intermedi non avviano un secondo giro.
  [Selezione P2P](p2p-selection.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano entrambi i riferimenti Java.
  Nel profilo `p2p-discovery` passano 145 test Rust con il filtro
  `p2p_`, con nove ignorati, e dieci regole architetturali sorgente.

## Verifiche del centoventisettesimo incremento

- Due binari Rust su loopback verificano che un peer misurato
  compaia nel roster e scompaia dopo SIGTERM. Lo scrape Prometheus
  resta accessibile e non espone una serie RTT per singolo peer.
  Java espone la serie e la rimuove dopo la partenza.
  [Membership P2P](p2p-membership.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano il riferimento Java e i nove test Rust di membership
  eseguiti con il binario locale.
  Passano anche dieci regole architetturali sorgente.

## Verifiche del centoventottesimo incremento

- Due peer pubblicano gli endpoint. La modifica di modo a EXCLUDED
  rimuove un endpoint dal roster usato dall’offload e il polling
  successivo contatta solo l’altro peer. La riattivazione richiede
  un nuovo annuncio prima di ripubblicare l’endpoint.
- Un peer ancora connesso, escluso dal predicato d’ingresso
  schedulato, ripete un messaggio già accettato. La richiesta scade
  e l’inbox resta vuota. Il predicato esclude anche un’identità
  sconosciuta nella prova del roster.
  [Trasporto P2P](p2p-wire-transport.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano due riferimenti Java, 146 test Rust P2P con nove ignorati,
  il test d’ingresso schedulato nel profilo one-shot e dieci regole
  architetturali sorgente.

## Verifiche del centoventinovesimo incremento

- Una registrazione Docker già pronta continua a esporre il conteggio
  delle repliche via HTTP mentre la sonda di una seconda registrazione
  resta sospesa. La seconda registrazione si conclude dopo il rilascio
  della sonda. Il test Java misurava la risposta per un nome diverso
  senza ragionare sul conteggio.
- La richiesta Docker Engine di creazione del container contiene il
  timeout della funzione quando manca un override per il timeout SDK.
  La stessa fixture verifica la conservazione del valore esplicito.
  [Ciclo di vita Docker](docker-lifecycle.md)
- Solo la funzione Docker one-shot avviata ottiene il token di
  sospensione dell’ammissione. Una funzione ordinaria avviata e un nome
  sconosciuto ricevono entrambi un rifiuto.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre riferimenti Java. Con le due nuove prove del ciclo di vita,
  la suite Rust con `container-deployment-provider,containerd-backend`
  conta 1.430 test passati e 14 ignorati. Dopo l’estensione della
  prova sul timeout, il filtro `docker_engine_tests` conta 123 test
  passati e uno ignorato. Passano dieci regole architetturali sorgente.

## Verifiche del centotrentesimo incremento

- Il riconciliamento Docker conserva la replica sana, sostituisce
  quella ferma e crea quella mancante. L’ammissione restituisce tutti
  e tre gli endpoint.
- Se la terza replica fallisce la readiness, l’Engine riceve la
  rimozione dei soli ID appena creati, in ordine inverso. La replica
  adottata rimane nel runtime e il provider non pubblica il gruppo.
- Se l’inventario attribuisce lo stesso indice a due ID distinti,
  il provider interrompe il recupero prima di sonde o mutazioni.
  [Ciclo di vita Docker](docker-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre riferimenti Java. Nella suite Rust del control plane
  con `container-deployment-provider,containerd-backend` passano
  1.433 test, con 14 ignorati. Passano dieci regole architetturali
  sorgente.

## Verifiche del centotrentunesimo incremento

- Dopo il recupero di una replica con prefisso legacy, lo scale-up
  crea solo la seconda replica e conserva il prefisso. Un nuovo
  lifecycle rilegge l’inventario Engine, adotta entrambe le repliche
  e pubblica una nuova identità di dispatch.
- La rimozione tenta tutte e tre le repliche anche se la seconda
  fallisce. Finché resta in pulizia l’ammissione è chiusa. Al retry
  un inventario Engine vuoto dimostra che l’ID ancora da rimuovere
  proviene dallo stato del provider.
  [Ciclo di vita Docker](docker-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano entrambi i riferimenti Java. Il filtro Rust
  `docker_engine_tests` passa 128 test con uno ignorato nel profilo
  `container-deployment-provider,containerd-backend`. Passano dieci
  regole architetturali sorgente.

## Verifiche del centotrentaduesimo incremento

- Mentre la rimozione Docker è pendente, il binario risponde
  `409 FUNCTION_REMOVAL_PENDING` al POST con lo stesso nome e
  al PUT del numero di repliche. Il catalogo resta identico e l’Engine
  non riceve richieste fino al successivo DELETE, che completa la pulizia.
- Un PATCH su un nome sconosciuto risponde 404 senza richiedere
  operazioni Docker e senza scrivere il catalogo. Il riferimento Java
  esercita il no-op interno del provider.
- Su due repliche Docker pronte, un PATCH della concorrenza da uno a due
  per replica aumenta i posti disponibili da due a quattro. I due
  permessi già acquisiti continuano a occupare un posto ciascuno e
  l’Engine non riceve richieste.
  [Ciclo di vita Docker](docker-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre riferimenti Java, il test binario Rust in namespace
  Linux isolati e il filtro `docker_engine_tests`, con 129 test
  passati e uno ignorato. Passano dieci regole architetturali sorgente.

## Verifiche del centotrentatreesimo incremento

- Lo scale-up Docker da una a tre repliche triplica i permessi di
  ammissione e conserva il timeout nell’ambiente. Nel test binario
  un runtime che trattiene la risposta fa scadere il budget HTTP
  originale di 500 ms e il chiamante riceve 408 con stato `timeout`.
- Dopo un PATCH di timeout e concorrenza, il provider accorda i
  nuovi permessi di ammissione e passa il nuovo timeout alle repliche
  sostituite. Il test binario prova anche il budget HTTP effettivo.
  Un’invocazione resta aperta oltre il limite precedente e termina
  con successo quando il runtime risponde. La prova passa sia con
  il retry del PATCH, sia con il recupero al riavvio.
  [Ciclo di vita Docker](docker-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano entrambi i riferimenti Java, due test binari Rust in
  namespace Linux isolati e il filtro `docker_engine_tests`, con
  130 test passati e uno ignorato. Passano dieci regole architetturali.

## Verifiche del centotrentaquattresimo incremento

- Il binario Docker registra via HTTP quattro coppie di nomi Java
  che producono lo stesso slug. Per ogni coppia crea due nomi
  container distinti e conserva nelle etichette i nomi originali.
  Tutte le 48 invocazioni raggiungono il runtime previsto.
- Java esercita il ripristino diretto nel provider dopo una
  cancellazione parziale. Nello stesso processo Rust il provider
  rifiuta la riconciliazione finché la rimozione è pendente e
  conserva l’ID per il nuovo DELETE. La prova verifica che, nel
  frattempo, l’Engine non riceva altre richieste e l’ammissione
  resti chiusa.
  [Ciclo di vita Docker](docker-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano cinque esecuzioni Java, quattro test binari Rust nei
  namespace locali e il filtro `docker_engine_tests`, con 130
  test passati e uno ignorato. Passano dieci regole architetturali.

## Verifiche del centotrentacinquesimo incremento

- Durante lo scale-up Docker, il binario risponde alle richieste di
  stato e invia una chiamata reale alla replica già pronta mentre
  la seconda attende la readiness. Rust espone il target di due
  repliche già registrato nel catalogo e una replica pronta. Il
  riferimento Java espone un target di una replica al confine del
  provider fino al completamento della scala.
- Una sonda one-shot iniziata prima dello scale-up non sovrascrive
  lo stato aggiornato. Dopo lo scarto della fotografia superata,
  la nuova lettura riporta due repliche pronte e l’ammissione
  autorizza un dispatch per ciascuna.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre riferimenti Java, quattro test binari Rust nei
  namespace locali e il filtro `docker_engine_tests`, con 131
  test passati e uno ignorato. Passano dieci regole architetturali.

## Verifiche del centotrentaseiesimo incremento

- Durante DELETE, una chiamata già arrivata al runtime Docker
  trattiene la rimozione. Il binario risponde 404 a una nuova
  invocazione e l’Engine non riceve richieste di pulizia finché la
  risposta precedente è sospesa. La chiamata in corso termina
  con HTTP 200 quando la fixture rilascia la risposta.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Con una sola replica ordinaria, il posto è occupato mentre la
  risposta del runtime è sospesa. Il task che riceve l’esito HTTP
  può riacquisirlo subito, sia dopo una risposta runtime 200 sia
  dopo un 500. Il test disabilita i retry.
  [Dispatch del control plane](control-plane-dispatch.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano due riferimenti Java, quattro test binari Rust nei
  namespace locali e il filtro `docker_engine_tests`, con 132
  test passati e uno ignorato. Passano dieci regole architetturali.

## Verifiche del centotrentasettesimo incremento

- Il binario Docker restituisce HTTP 500 se fallisce la creazione
  della terza replica. Le due repliche pronte servono le invocazioni
  e il retry crea soltanto la terza. Lo shrink conserva la replica
  la cui rimozione è fallita e il retry rimuove soltanto quell’ID.
  La stessa prova verifica la prima rimozione fallita nello shrink
  da una replica a zero. La seconda eccezione iniettata nel proxy
  dal riferimento Java è specifica di quel proxy.
- Una replica one-shot occupata rimane di proprietà del provider
  durante lo shrink fallito, con disponibilità a zero e ammissione
  chiusa. La ricevuta del runtime che conferma il rilascio consente
  al retry di rimuovere soltanto l’ID originale.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano quattro riferimenti Java, cinque test binari Rust nei
  namespace locali e il filtro `docker_engine_tests`, con 133
  test passati e uno ignorato. Passano dieci regole architetturali.

## Verifiche del centotrentottesimo incremento

- Una chiamata one-shot accettata durante la pausa resta accodata
  sia con la replica precedente ancora presente sia con l’allocazione
  già vuota. La replica sostitutiva usa un diverso ID Engine e un
  diverso listener loopback. Dopo la pubblicazione riceve una sola
  chiamata e la ricevuta corrisponde all’ID restituito al chiamante.
  Il runtime precedente non riceve invocazioni e la coda si svuota.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano entrambe le varianti Java e il filtro `docker_engine_tests`
  con `container-deployment-provider,containerd-backend,sync-queue`,
  con 136 test passati e uno ignorato. Passano dieci regole architetturali.

## Verifiche del centotrentanovesimo incremento

- Due ticket `SyncQueue` conservano ID e deadline assolute
  dalla coda iniziale fino allo shrink one-shot. Dopo la
  pubblicazione, il secondo ticket conserva la propria deadline
  mentre resta in coda. Quando lo scheduler lo avvia dopo la
  prima risposta HTTP, il runtime precedente può ancora
  trattenere il posto fisico. Il secondo dispatch attende la
  ricevuta di rilascio ed esegue con l’ID originale.
- Il riferimento Java sul downscale senza rilascio fisico ha già
  copertura Rust in `one_shot_scale_down_keeps_the_busy_replica_until_physical_release`.
  La prima richiesta mantiene l’ID e il retry lo rimuove solo dopo
  la ricevuta correlata.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano entrambi i riferimenti Java. Il filtro `docker_engine_tests`
  con `container-deployment-provider,containerd-backend,sync-queue`
  conta 137 test passati e uno ignorato. Passano dieci regole
  architetturali. La lettura delle deadline è compilata solo nei test.

## Verifiche del centoquarantesimo incremento

- Due richieste sono accettate mentre l’ammissione one-shot è
  sospesa. Dopo la riapertura, la prima restituisce la risposta
  HTTP ma conserva il posto fisico. La seconda esce dalla coda
  dello scheduler e aspetta il posto. Scade con HTTP 503 e
  `RUNTIME_HANDLER_SATURATED` prima del timeout del chiamante.
  Non arriva al runtime. Dopo la ricevuta di rilascio, una nuova
  richiesta con un ID diverso accede alla stessa replica.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passa il riferimento Java. Il filtro `docker_engine_tests`
  con `container-deployment-provider,containerd-backend,sync-queue`
  conta 138 test passati e uno ignorato. Passano dieci regole
  architetturali.

## Verifiche del centoquarantunesimo incremento

- Con la seconda invocazione già accodata, la fixture sblocca
  insieme la risposta HTTP della prima e la ricevuta di rilascio
  fisico. Entrambe completano con il proprio ID e raggiungono una
  sola volta la replica superstite.
- Il provider Docker esegue 64 acquisizioni consecutive mentre
  la prima sonda di ciascun turno può già leggere la ricevuta
  valida. Ogni acquisizione riesce sulla stessa replica.
  Il riferimento Java ripete 3.000 volte il caso del proprio pool.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passa il riferimento Java. Il filtro `docker_engine_tests`
  con `container-deployment-provider,containerd-backend,sync-queue`
  conta 140 test passati e uno ignorato. Passano dieci regole
  architetturali.

## Verifiche del centoquarantaduesimo incremento

- A parità di URL Docker, la sostituzione richiede una prova che
  il nuovo runtime sia inattivo. Dopo la riconciliazione, una
  ricevuta tardiva della vecchia replica completa solo
  l’osservazione precedente. Il posto occupato sulla nuova
  replica si libera solo con una ricevuta della sua incarnazione.
- Una riconciliazione di due repliche mantiene la pausa se
  fallisce la prima sonda oppure se fallisce la seconda dopo
  una prima prova valida. Il target precedente resta invariato
  in entrambi i casi. Dopo due prove valide, il token della
  vecchia composizione non può riaprire l’ammissione.
- Java esercita questi casi aggiornando i backend del proxy.
  Le prove Rust esercitano la riconciliazione Docker e la pausa
  esplicita, senza modifiche alla logica di produzione.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano entrambi i riferimenti Java. Il filtro `docker_engine_tests`
  con `container-deployment-provider,containerd-backend,sync-queue`
  conta 142 test passati e uno ignorato. Passano dieci regole
  architetturali.

## Verifiche del centoquarantatreesimo incremento

- Un errore temporaneo della sonda mantiene la pausa Docker one-shot.
  La riconciliazione riprende dopo una nuova prova idle della stessa
  incarnazione. Il token della membership invariata permette la
  riapertura esplicita e il container conserva il proprio ID.
- Durante lo scale-up, la prova d’incarnazione della seconda replica
  resta sospesa. La lease della prima autorizza l’invio e può essere
  chiusa. La seconda diventa ammissibile dopo il completamento della
  prova.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano entrambi i riferimenti Java. Il filtro `docker_engine_tests`
  con `container-deployment-provider,containerd-backend,sync-queue`
  conta 144 test passati e uno ignorato. Passano dieci regole
  architetturali.

## Verifiche del centoquarantaquattresimo incremento

- Le varianti Docker ordinaria e one-shot inviano readiness e
  invocazioni alla porta pubblicata restituita dall’Engine dopo
  il riavvio. La porta precedente rimane raggiungibile ma non
  riceve richieste. Il catalogo conserva il prefisso e il provider
  genera una nuova identità di dispatch senza ricreare il container
  o esporre un endpoint proxy.
- Il riferimento Java esercita anche gli override del naming
  tramite sottoclasse. Le prove Rust verificano invece l’identità
  e il prefisso registrati dal provider Docker.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano tre esecuzioni Java, tre prove binarie Rust di loopback
  e cinque prove binarie Rust di rete nominata in namespace locali.
  Passano dieci regole architetturali.

## Verifiche del centoquarantacinquesimo incremento

- La fixture nativa `product_launch_on_native_daemon` riesegue il
  ripristino containerd del catalogo. `verify_published_startup` verifica
  che l’unico ID ammesso sia quello del task recuperato, con PID
  invariato. L’URL di registrazione coincide con quello della replica.
  L’invocazione risulta nella ricevuta SDK dello stesso indirizzo con lo
  stesso ID di esecuzione e tentativo 1. DELETE ritira l’ammissione,
  respinge una lease già riservata prima del send HTTP e termina dopo
  il rilascio, rimuovendo il task.
- Il riferimento Java lascia `endpointUrl` vuoto. Il provider ordinario
  containerd Rust pubblica l’URL diretto della replica. Il test copre
  il routing diretto e registra questa differenza dell’API.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- `forecasting_rejects_invalid_model_parameters_before_binding` porta le
  quattro configurazioni invalide del riferimento Java al binario Rust e
  verifica il campo indicato dall’errore. Passano entrambi i riferimenti
  Java, la fixture nativa containerd e tutti e tre i test Rust del
  profilo forecasting in entrambe le configurazioni, sia con la sola
  feature `forecasting` sia con `forecasting,forecasting-wasm,runtime-config`.
  [Osservazioni e modelli](forecasting-observations.md)
- Revisione e proposta del caso forecasting con DeepSeek via Claude Code
  `--effort xhigh`. La prima esecuzione containerd si è fermata nel bridge CNI
  prima delle nuove asserzioni. Il rilancio con diagnostica CNI e BusyBox
  statico è riuscito. L’analizzatore ha superato le dieci regole dichiarate.

## Verifiche del centoquarantaseiesimo incremento

- Lo scale-up ordinario Docker richiede quattro repliche. Il timeout di
  readiness su r3 lascia r1 e r2 ammissibili all’invio. Il test esamina
  le richieste all’Engine e verifica la cancellazione per ID di r3.
  L’avvio in serie si ferma prima di r4. Java avvia le due repliche
  in parallelo e rimuove anche r4. Il retry Rust completa il prefisso
  senza cambiare l’identità di dispatch pubblicata.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione del confine di equivalenza con DeepSeek via Claude Code
  `--effort xhigh`. Passa il riferimento Java. La suite del provider
  Docker passa 144 test con uno ignorato di default. Passano formato,
  controllo del diff e dieci regole architetturali dichiarate.

## Verifiche del centoquarantasettesimo incremento

- `republishing_after_drain_timeout_reopens_ordinary_admission` fissa il
  tempo con Tokio. Il drain di una replica occupata scade. La
  ripubblicazione conserva l’identità e l’occupazione della replica.
  Dopo il rilascio, una nuova lease per quella stessa replica autorizza
  l’invio. [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Proposta elaborata con DeepSeek via Claude Code `--effort xhigh`,
  adattata alle firme del pool effettivo dopo un primo incarico scaduto.
  Passano il riferimento Java, i 19 test mirati del pool e dieci regole
  architetturali dichiarate. Prima dell’aggiunta del caso del pool, la
  suite completa di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  ha passato 1.476 test, con 14 ignorati e zero fallimenti.

## Verifiche del centoquarantottesimo incremento

- `retained_admission_requires_the_current_provider_pause_and_keeps_occupied_slots`
  usa due istanze Docker con allocazione equivalente. Il provider rifiuta
  il token superato e quello dell’altra istanza mentre è ancora in pausa.
  Il token corrente riapre una sola volta conservando il lavoro già inviato.
  La seconda replica resta disponibile. La prima torna utilizzabile solo
  dopo la ricevuta del tentativo corretto. Durante la rotazione il provider
  non effettua richieste all’Engine.
- Il provider Rust riceve un token opaco. Il parametro di epoca fornito
  separatamente dal chiamante è specifico del confine Java.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Passano quattro riferimenti Java. Il filtro dei provider Docker con
  `container-deployment-provider,containerd-backend,sync-queue` conta
  145 test passati e uno ignorato. Passano formato, controllo del diff e
  dieci regole architetturali dichiarate.
- Due richieste tramite Claude Code e DeepSeek `--effort xhigh` sono
  scadute senza una proposta. La prova è stata implementata localmente
  dopo il confronto con i quattro test Java e le firme Rust esistenti.

## Verifiche del centoquarantanovesimo incremento

- `one_shot_scale_down_keeps_the_busy_replica_until_physical_release`
  prova entrambe le modalità di riapertura dopo un drain scaduto. Il
  tentativo errato conserva la riserva. La ricevuta del tentativo
  corretto libera il lavoro fisico, ma la replica in drain continua a
  rifiutare l’ammissione. Il retry rimuove l’ID esatto. La revisione con
  DeepSeek via Claude Code `--effort xhigh` ha suggerito di verificare la
  correlazione delle ricevute e le chiamate effettive verso l’Engine.
- Passano i due riferimenti Java e 145 test Rust dei provider Docker,
  con uno ignorato di default. [Ciclo di vita dei runtime](container-runtime-lifecycle.md)

## Verifiche del centocinquantesimo incremento

- La prova `paused_runtime_recovers_after_a_fresh_proof_of_the_same_incarnation`
  distingue una nuova prova della stessa incarnazione, che conserva lo
  slot, da una sostituzione. Sullo stesso Engine ID e URL verifica il ciclo
  A → B → A. Il token precedente resta invalido e il dispatch resta chiuso
  fino alla pausa corrente. La riconciliazione usa solo letture dell’Engine.
- Il provider Rust può adottare uno slot verificato e riaprirlo con un
  nuovo token. Il pool Java conserva lo slot precedente in drain. Il test
  Java che passa attraverso un’allocazione vuota resta parzialmente coperto
  dal ciclo di incarnazione Rust. [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Passano entrambi i riferimenti Java e 145 test Rust dei provider Docker,
  con uno ignorato di default. Passano formato, controllo del diff e dieci
  regole architetturali dichiarate. Revisione con DeepSeek via Claude Code
  `--effort xhigh`, con controllo esplicito che un token rifiutato lasci
  realmente chiuso il dispatch.

## Verifiche del centocinquantunesimo incremento

- `old_pause_cannot_reopen_the_same_replica_after_empty_membership`
  verifica zero repliche pronte e poi la riscoperta dello stesso ID,
  indirizzo e incarnazione. In entrambe le transizioni il vecchio token
  viene rifiutato. Un token nuovo autorizza il dispatch al termine della
  riscoperta. L’Engine riceve esclusivamente richieste di lettura dopo
  il provisioning iniziale.
- `retained_admission_requires_the_current_provider_pause_and_keeps_occupied_slots`
  usa il trasporto HTTP di produzione e riceve 504 prima della prova
  di rilascio. `RequireIdle` resta chiuso. Dopo `RetainOccupied`, la
  seconda replica risponde 200 e la prima resta riservata finché compare
  la ricevuta corretta. Rimane il caso dell’ingresso preaccettato con
  replica conservata e 504 nella stessa prova end-to-end.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Revisione di entrambi i casi con DeepSeek via Claude Code
  `--effort xhigh`. La prima richiesta sul passaggio per zero repliche è
  scaduta, la seconda ha restituito la revisione. Passano tre riferimenti
  Java, 146 test Rust del provider con uno ignorato e dieci regole
  architetturali dichiarate. Passano formato e controllo del diff.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.479 test con 14 ignorati e zero fallimenti.

## Verifiche del centocinquantaduesimo incremento

- `docker_one_shot_preaccepted_call_uses_free_replica_after_retained_rotation`
  usa il router, il coordinatore, lo scheduler e il provider effettivi
  con due runtime HTTP locali. Dopo il 504 emesso dal primo runtime,
  lo scheduler accetta un secondo ticket prima della pubblicazione
  della stessa allocazione. La pubblicazione fa inviare il ticket
  una volta al secondo runtime, che risponde 200 con lo stesso ID
  di esecuzione nel risultato dell’API.
- Dopo la ricevuta del secondo runtime, una nuova lease conferma che
  il suo slot è libero. Il primo runtime conserva l’esecuzione del 504
  fino alla propria ricevuta. Durante la rotazione l’Engine riceve solo
  letture. [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Passano il riferimento Java, il test Rust mirato e dieci regole
  architetturali dichiarate. La revisione con DeepSeek via Claude Code
  `--effort xhigh` ha verificato l’ordine dei passaggi, la correlazione
  del ticket e la prova che il primo slot è ancora occupato quando il
  secondo è libero.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.480 test con 14 ignorati e zero fallimenti.

## Verifiche del centocinquantatreesimo incremento

- La variante Docker di `docker_one_shot_waiter_dispatches_once_to_the_replacement`
  usa quota di attesa unitaria durante la pausa. Un secondo chiamante
  riceve 429 con risorsa `waiter`. Disconnettere il primo libera la quota
  di attesa e conserva il suo ticket. Dopo la pubblicazione, il ticket
  originario e quello del nuovo chiamante arrivano una sola volta alla
  replica sostitutiva, con ricevute correlate. La vecchia replica non
  riceve invocazioni. Il riferimento Java chiude invece un target di
  dispatch interno non ancora inviato.
- `sent_attempt_remains_occupied_after_the_dispatch_owner_drops` verifica
  che un’osservazione positiva della readiness lasci in uso la riserva
  non ancora inviata. La disponibilità torna dopo il drop del proprietario.
  Il meccanismo del `CompletableFuture` è specifico del test Java.
  [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Passano entrambi i riferimenti Java. DeepSeek via Claude Code
  `--effort xhigh` ha rivisto le prove, con particolare attenzione a
  distinguere quota del chiamante, ticket accettato e riserva fisica.
  Passano formato, controllo del diff e dieci regole architetturali dichiarate.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.480 test con 14 ignorati e zero fallimenti.

## Verifiche del centocinquantaquattresimo incremento

- `lagging_release_receipts_follow_the_configured_observer_interval`
  usa il valore predefinito Rust di 250 ms. Dopo una e tre risposte
  `ACTIVE` registra le sonde ricevute e trattiene la risposta finale.
  Finché la ricevuta `RELEASED` è trattenuta lo slot resta occupato.
  La ricevuta correlata permette una nuova acquisizione.
- Gli intervalli tra le sonde impongono almeno 250 ms con una risposta
  `ACTIVE` e 750 ms con tre. I riferimenti Java usano rispettivamente
  una media inferiore a 4 ms e una soglia di 150 ms. La cadenza
  predefinita Rust è diversa. Il test non introduce una soglia temporale
  di accettazione e non modifica il default.
- Il rifiuto dei token ritirati è verificato dalle prove del provider e
  del coordinatore già esistenti. I quattro valori di epoca Java invalidi
  si riferiscono a un argomento che il token opaco Rust non espone.
- Passano sette esecuzioni Java, 148 test Rust del provider con uno
  ignorato e dieci regole architetturali dichiarate. Passano formato e
  controllo del diff. DeepSeek via Claude Code `--effort xhigh` ha
  rivisto entrambi i confronti. [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.481 test con 14 ignorati e zero fallimenti.

## Verifiche del centocinquantacinquesimo incremento

- La stessa build del workload SDK originale è stata usata per entrambi
  i riferimenti Java e per la prova Rust. Il test Rust adotta il processo
  in loopback tramite il provider Docker. La discovery dell’Engine è
  simulata, mentre invocazioni e ricevute arrivano dal processo SDK.
- HTTP 400 e 413 producono ricevute correlate con `handlerStarted=false`.
  HTTP 500 `HANDLER_ERROR` e 200 producono ricevute con
  `handlerStarted=true`. In ogni caso lo slot torna disponibile dopo
  la ricevuta `RELEASED`. Il test usa il trasporto HTTP e il percorso di
  prova della lease del provider. [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Passano i due riferimenti Java e il test Rust con il binario SDK. Passano
  anche formato, controllo del diff e dieci regole architetturali dichiarate.
  DeepSeek via Claude Code `--effort xhigh` ha rivisto le prove su
  risposta, ricevuta e riuso della riserva.

Per riprodurre la prova Rust, impostare `java_reference` alla copia del
riferimento Java fissato e `sdk_target` a un percorso assoluto per gli
artefatti Cargo. Dalla radice del port Rust eseguire:

```sh
cargo build --locked --offline \
  --manifest-path "$java_reference/functions/rust/one-shot-workload/Cargo.toml" \
  --target-dir "$sdk_target"
NANOFAAS_ONE_SHOT_WORKLOAD_BINARY="$sdk_target/debug/one-shot-workload" \
  cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
    --features container-deployment-provider,containerd-backend,sync-queue --lib \
    original_sdk_refusals_and_handler_errors_preserve_execution_evidence -- --ignored
```

SHA-256 del workload usato in questa esecuzione
`4f3825f6a7369491c3e78c8288b68da74c41f36bb5a8a6cbc891f7ad56d5ad7a`.

La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
passa 1.481 test con 15 ignorati e zero fallimenti. Il caso con SDK
originale, ignorato nel profilo ordinario, è passato nell’esecuzione
esplicita mostrata sopra.

## Verifiche del centocinquantaseiesimo incremento

- `original_sdk_cpu_timeout_keeps_the_replica_occupied_until_release`
  usa lo stesso workload SDK del riferimento Java. L’SDK restituisce
  504 dopo il timeout dell’handler di 10 ms durante il carico CPU del
  caso originale. La ricevuta correlata riporta `ACTIVE` e il provider
  impedisce un’altra acquisizione prima e dopo il drop della lease HTTP.
- Dopo la ricevuta `RELEASED`, lo stesso indirizzo torna disponibile.
  Le metriche del runtime riportano zero handler attivi e un campione
  di occupazione. Il workload HTTP è reale e locale. La discovery
  Docker è simulata e riceve solo letture. [Ciclo di vita dei runtime](container-runtime-lifecycle.md)
- Passano il riferimento Java, le due prove Rust con workload SDK e
  dieci regole architetturali dichiarate. Passano formato e controllo
  del diff. DeepSeek via Claude Code `--effort xhigh` ha rivisto le
  asserzioni di correlazione e il limite di attesa della prova.

Con `NANOFAAS_ONE_SHOT_WORKLOAD_BINARY` impostata come nell’incremento
precedente, usare il filtro `original_sdk_` con `-- --ignored` per
eseguire entrambe le prove Rust con il workload SDK.

La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
passa 1.481 test con 16 ignorati e zero fallimenti. Le due prove SDK,
ignorate nel profilo ordinario, passano nell’esecuzione esplicita.

## Verifiche del centocinquantasettesimo incremento

- `gateway_tickets_preserve_admission_eligibility_and_retry_deadlines`
  usa il router, il trasporto HTTP e il callback di completamento. Nei
  profili FunctionQueue e SyncQueue verifica ammissione ed eleggibilità
  del ticket iniziale, identità e generazione del retry, range del jitter
  effettivo e cap per funzione pari a 10. Per SyncQueue verifica anche
  l’origine della deadline nella finestra di attesa del gateway.
- Il clock iniettato Java consente il confronto con un singolo istante
  esatto. La prova Rust delimita le letture di `Instant` con gli istanti
  osservati prima e dopo l’operazione. La lettura dei ticket è compilata
  solo nei test. [Gateway e accodamento](control-plane-enqueuer.md)
- Passano tre riferimenti Java, la prova Rust mirata e dieci regole
  architetturali dichiarate. Passano formato e controllo del diff.
  DeepSeek via Claude Code `--effort xhigh` ha rivisto le asserzioni.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.482 test con 16 ignorati e zero fallimenti.

## Verifiche del centocinquantottesimo incremento

- `retry_publication_rejects_stale_attempts_and_reclaims_tickets_after_terminal_selection`
  usa il publisher FunctionQueue. Un callback obsoleto lascia intatto
  il retry preparato. Se l’esecuzione termina prima della presa in
  carico, il publisher non inserisce alcun ticket. Se termina dopo,
  la pubblicazione incrementa il contatore ma il controllo finale
  rimuove subito il ticket. L’esito terminale consegnato e archiviato
  resta lo stesso. Alla fine non rimangono grant, riserve di coda
  o riferimenti all’input.
- Il punto di controllo è per singola istanza e compilato solo nei test.
  Forza l’ordine delle operazioni in modo deterministico. La prova
  verifica la logica della gara, senza dipendere dalla temporizzazione
  di due thread. [Gateway e accodamento](control-plane-enqueuer.md)
- Passano tre riferimenti Java, la prova Rust mirata e dieci regole
  architetturali dichiarate. Passano formato e controllo del diff.
  DeepSeek via Claude Code `--effort xhigh` ha rivisto le asserzioni.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.483 test con 16 ignorati e zero fallimenti.

## Verifiche del centocinquantanovesimo incremento

- `sync_retry_cannot_publish_into_a_same_name_replacement` sostituisce
  la generazione dopo la presa in carico del retry e prima della sua
  pubblicazione. Il gateway sync respinge il retry, consegna il 503
  originario e lascia libera la coda. La nuova registrazione riceve il
  grant della propria invocazione e la prova verifica il rilascio degli
  input. Il riferimento Java cattura il ticket originario con un mock.
  Il motore Java reale controlla che la generazione sia ancora attiva.
  [Gateway e accodamento](control-plane-enqueuer.md)
- Passano il riferimento Java, la prova mirata Rust, formato, controllo
  del diff e dieci regole architetturali dichiarate. Revisione con
  DeepSeek via Claude Code `--effort xhigh`.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.484 test con 16 ignorati e zero fallimenti.

## Verifiche del centosessantesimo incremento

- `dispatch_during_fresh_admission_settles_reservation_and_wait_sample`
  esegue un pass reale del motore tra la pubblicazione e il conteggio
  dell’ammissione. Verifica una riserva prima del pass e zero dopo,
  la consegna del grant, un’ammissione e un campione di dispatch.
  La rimozione azzera la storia per funzione e conserva la storia
  globale. Il punto di controllo è per istanza e compilato solo nei
  test. [Gateway e accodamento](control-plane-enqueuer.md)
- Passano il riferimento Java, la prova mirata Rust, formato, controllo
  del diff e dieci regole architetturali dichiarate. Revisione con
  DeepSeek via Claude Code `--effort xhigh`.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.485 test con 16 ignorati e zero fallimenti.

## Verifiche del centosessantunesimo incremento

- `sync_retry_at_or_after_its_gateway_deadline_preserves_the_original_error`
  pubblica un retry realmente preparato nel gateway con eleggibilità
  alla scadenza o un millisecondo dopo. In entrambi i casi osserva
  un solo TIMEOUT, nessun invio al trasporto, nessuna ammissione
  e l’errore originario. Alla fine coda e input sono liberi.
  Il riferimento di tempo è per istanza e compilato solo nei test.
  [Gateway e accodamento](control-plane-enqueuer.md)
- Passano il riferimento Java, la prova Rust nel profilo combinato,
  il controllo del diff, il formato e dieci regole architetturali
  dichiarate. Revisione con DeepSeek via Claude Code `--effort xhigh`.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.486 test con 16 ignorati e zero fallimenti.

## Verifiche del centosessantaduesimo incremento

- `dispose_drains_all_delayed_work_when_removal_callbacks_panic`
  drena due ticket differiti con il motore reale e una fixture in cui
  entrambi i callback di rimozione vanno in panic. Verifica una chiamata
  e un rilascio per ticket, indici e riserve vuoti, e rifiuto di nuove
  ammissioni. La prova copre il drenaggio del motore. Java trattiene le
  eccezioni dei callback. Rust propaga il primo panic interno dopo il
  drenaggio. [Gateway e accodamento](control-plane-enqueuer.md)
- Passano il riferimento Java, la prova Rust nel profilo combinato,
  il controllo del diff, il formato e dieci regole architetturali
  dichiarate. Revisione con DeepSeek via Claude Code `--effort xhigh`.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.487 test con 16 ignorati e zero fallimenti.

## Verifiche del centosessantatreesimo incremento

- `removing_and_reregistering_a_function_cannot_revive_its_waiting_retry`
  attraversa il router e il trasporto HTTP locale. Dopo aver osservato
  il retry pendente, elimina e registra nuovamente la funzione con un
  altro endpoint. Verifica il vecchio 503 anche via GET, una richiesta
  per endpoint con ID distinti e il rilascio degli input e dei lease
  oltre la finestra del retry. Con la coda, il ticket rimosso conclude
  con `FUNCTION_REMOVED`. Il riferimento Java forza il callback di un
  timer già cancellato. [Gateway e accodamento](control-plane-enqueuer.md)
- Passano il riferimento Java, formato, controllo del diff e dieci regole
  architetturali dichiarate. La suite `retry_scheduling` passa 16 test
  nel core senza feature e 17 nella build con `sync-queue`, dove il
  test usa il profilo FunctionQueue. La prova d’integrazione con il
  provider Docker si ferma all’avvio perché manca la CLI locale.
  Revisione con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centosessantaquattresimo incremento

- `direct_terminal_selection_blocks_retry_publication_for_the_same_attempt`
  consegna il successo e mantiene il record vivo mentre arriva un errore
  dello stesso tentativo. L’errore lascia invariati l’esito e i contatori
  di retry, accodamento, rifiuto e dispatch. Il controllo positivo
  esistente verifica che lo stesso percorso pubblichi un retry per
  un tentativo ancora attivo. [Gateway e accodamento](control-plane-enqueuer.md)
- La suite di libreria core senza feature passa 1.426 test con 13
  ignorati e zero fallimenti. La prima compilazione evidenziava una
  dipendenza della fixture Docker da una costante disponibile solo con
  il provider. La fixture usa ora esplicitamente lo stesso intervallo
  di 250 ms e il suo test passa nel core.
- Passano il riferimento Java, formato, controllo del diff e dieci regole
  architetturali dichiarate. Revisione con DeepSeek via Claude Code
  `--effort xhigh`.

## Verifiche del centosessantacinquesimo incremento

- `idle_budget_uses_safety_bounds_and_rounds_up_sub_millisecond_events`
  isola un ticket differito di un anno, conferma che occupa la coda
  e verifica il budget finito del worker. Java usa il proprio quantum
  di un giorno e un istante massimo.
- `shutdown_during_retry_publication_refuses_the_ticket_and_releases_input`
  usa lo shutdown di `AppState` dopo la presa in carico del retry e
  prima dell’inserimento nel motore. Nessun ticket o grant sopravvive,
  il waiter si chiude una volta, il worker si arresta e tutte le risorse
  dell’invocazione sono rilasciate. Il test Java esercita l’installazione
  del suo timer. [Gateway e accodamento](control-plane-enqueuer.md)
- Passano i due riferimenti Java, formato, controllo del diff e dieci
  regole architetturali dichiarate. Revisione con DeepSeek via
  Claude Code `--effort xhigh`.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.488 test con 16 ignorati e zero fallimenti.

## Verifiche del centosessantaseiesimo incremento

- `repeated_worker_wakes_dispatch_one_eligible_delayed_ticket` usa il
  worker reale e un clock controllato. Prima dell’eleggibilità osserva
  un pass senza consegne. Invia due segnali all’eleggibilità e forza
  un pass ulteriore dopo il rilascio del lease. Verifica una sola
  acquisizione, consegna e restituzione. Rust può accorpare i segnali
  ravvicinati. Java esercita due chiamate del callback del timer prima
  che ritorni `schedule`. [Gateway e accodamento](control-plane-enqueuer.md)
- Passano il riferimento Java, formato, controllo del diff e dieci regole
  architetturali dichiarate. Revisione con DeepSeek via Claude Code
  `--effort xhigh`.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.489 test con 16 ignorati e zero fallimenti.

## Verifiche del centosessantasettesimo incremento

- `submit_failure_releases_the_lease_before_rejection_and_finishes_the_reservation`
  verifica un solo rifiuto dopo più passaggi e dopo la vecchia scadenza.
  Il lease si libera prima del rifiuto, il payload è distrutto una
  volta e nessuna consegna raggiunge il trasporto.
- `overlapping_submit_callbacks_keep_both_reservations_until_each_settles`
  tiene due consegne distinte in corso attraverso due passaggi del
  motore e verifica il rifiuto di un terzo ticket quando la coda è
  piena. La fine della consegna interna lascia riservato il posto della
  consegna esterna. Il test Java esercita il riarmo ricorsivo della
  stessa consegna. [Gateway e accodamento](control-plane-enqueuer.md)
- Passano i due riferimenti Java. Revisione con DeepSeek via Claude
  Code `--effort xhigh`. La suite di libreria con
  `container-deployment-provider,containerd-backend,sync-queue` passa
  1.490 test con 16 ignorati e zero fallimenti.

## Verifiche del centosessantottesimo incremento

- `shutdown_after_fresh_queue_insertion_returns_one_closed_response`
  attraversa il router SyncQueue e chiude `AppState` dopo l’inserimento
  del ticket. Verifica una sola ammissione, il 503 al chiamante, nessun
  dispatch o rifiuto di policy e il rilascio del ticket, degli input
  e della chiave. Una nuova richiesta trova il sistema chiuso. Il
  riferimento Java usa il ritorno booleano e il callback dell’executor.
  [Gateway e accodamento](control-plane-enqueuer.md)
- Passa il riferimento Java. Revisione con DeepSeek via Claude Code
  `--effort xhigh`. La suite di libreria con
  `container-deployment-provider,containerd-backend,sync-queue` passa
  1.491 test con 16 ignorati e zero fallimenti.

## Verifiche del centosessantanovesimo incremento

- `executorShutdown_terminatesTheRequestWithoutOrphanedQueuedState`
  ha già un equivalente Rust per l’invariante in
  `direct_profile_refuses_retry_after_a_transport_failure`. Il profilo
  Direct della build con `async-queue` non dispone di uno scheduler
  dei retry. Dopo un solo POST registra ERROR, restituisce il 503 e
  non lascia retry o riserve. Java spegne l’executor prima del primo
  tentativo. [Retry e backoff](control-plane-retry.md)
- Passano il riferimento Java, il test Rust mirato e l’intera suite
  `m3_async_queue` con 27 test, zero ignorati e zero fallimenti.
  Revisione con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centosettantesimo incremento

- `lowering_capacity_after_acquire_keeps_the_lease_and_blocks_later_work`
  riduce il tetto dopo l’acquisizione e prima del commit, conserva la
  prima consegna e blocca la seconda fino alla riapertura del tetto.
- `terminal_removal_after_submit_still_finds_the_delayed_retry` verifica
  che il retry sopravviva nell’indice alla fine del submit precedente.
  La rimozione per ID lo raggiunge e l’eleggibilità successiva non
  produce alcuna consegna.
- `removed_generation_keeps_submitting_reservation_until_its_callback_returns`
  esercita entrambe le policy. La registrazione sostitutiva resta
  bloccata dal limite per nome fino al rilascio del posto in submit.
  [Scheduler del runtime](runtime-scheduler.md)
- Passano i tre riferimenti Java. Il riferimento parametrizzato sulla
  rimozione esercita entrambe le policy. Revisione con DeepSeek via
  Claude Code `--effort xhigh`. La suite di libreria con
  `container-deployment-provider,containerd-backend,sync-queue` passa
  1.494 test con 16 ignorati e zero fallimenti.

## Verifiche del centosettantunesimo incremento

- `default_state_capacity_rejects_the_8193rd_live_function` raggiunge
  il limite reale con 8.192 nomi vivi e altrettanti campioni. Un nome
  nuovo riceve infinito e i campioni esistenti restano disponibili.
- `estimating_an_unknown_function_evicts_only_the_idle_state_at_capacity`
  stima 5 s dopo l’espulsione di uno stato scaduto. I due stati recenti
  conservano ciascuno la stima di 10 s, senza introdurre nuovi
  campioni. [Stimatore di attesa](runtime-scheduler.md)
- Passano entrambi i riferimenti Java, formato, controllo del diff e
  dieci regole architetturali dichiarate. La suite di libreria con
  `container-deployment-provider,containerd-backend,sync-queue` passa
  1.495 test con 16 ignorati e zero fallimenti.
- Revisione dei due casi di retention con DeepSeek via Claude Code
  `--effort xhigh`.

## Verifiche del centosettantaduesimo incremento

- `recording_a_warmed_function_stays_within_the_java_allocation_budget`
  compila lo stesso sorgente privato in un eseguibile di prova separato.
  Una controprova verifica il conteggio di un’allocazione deliberata.
  Escluso il riscaldamento, il thread dello stimatore richiede 0 byte
  all’allocatore per un milione di campioni di un unico nome. Il limite
  del riferimento è inferiore a 64 KiB. Il test controlla anche che
  tutti i campioni siano presenti. [Stimatore di attesa](runtime-scheduler.md)
- Passano il riferimento Java e i quattro test dell’eseguibile Rust
  locale, compresi i tre test interni inclusi con il sorgente.
  Revisione con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centosettantatreesimo incremento

- `sync_and_async_requests_share_one_backlog_for_each_registered_policy`
  trattiene il lease della stessa funzione e osserva insieme i due
  ticket via router. Dopo il rilascio, la risposta sync e il GET async
  confermano il completamento. Il trasporto riceve ogni coppia ID e
  input una sola volta. La build combinata esercita entrambe le policy.
- `remote_native_refusal_keeps_live_and_replay_views_distinct` verifica
  anche il GET canonico. Conserva status 429 e `retry-after: 1` dallo
  stesso rifiuto su loopback osservato nel replay, con un solo POST
  remoto. [Scheduler del runtime](runtime-scheduler.md)
- Passano i due riferimenti Java, inclusa la prova parametrizzata
  sotto entrambe le policy. In Rust passano 14 test della suite
  `m3_sync_queue` nella build sync e 14 nella build combinata. Passa
  anche il test a processo offload con il binario `ordinary-offload-preview`.
  Revisione con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centosettantaquattresimo incremento

- `seeded_scheduler_model_keeps_retries_and_terminal_outcomes_consistent`
  esegue 10.000 operazioni con seme fisso sul motore, sul registro
  di capacità e sulla transizione di conclusione reali. Il trasporto
  simulato consuma grant e restituisce callback. Dopo ogni operazione
  il modello confronta stati, riserve, lease, input e identità dei
  tentativi. Verifica che il ciclo eserciti retry, successi, esaurimento,
  scadenze, rimozioni e callback obsoleti con più esecuzioni attive.
- Passano il riferimento Java, il nuovo modello e il modello Rust
  esistente del solo motore. Formato, controllo del diff e dieci regole
  architetturali dichiarate passano. Revisione con DeepSeek via Claude
  Code `--effort xhigh`.
- La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.496 test con 16 ignorati e zero fallimenti. La scheda
  [Scheduler del runtime](runtime-scheduler.md) classifica tutti i
  suoi 171 metodi senza voci parziali.

## Verifiche del centosettantacinquesimo incremento

- `deleting_a_function_settles_its_pending_sync_ticket` verifica anche
  il 404 senza ID con funzione assente e la nuova ammissione SyncQueue
  sul giusto endpoint dopo la registrazione. Il vecchio esito rimane
  immutato.
- `sync_counters_progress_while_a_registration_listener_is_held`
  osserva un’ammissione e un rifiuto della funzione A prima di sbloccare
  il listener della ri-registrazione di B. Java usa la callback del
  registro dei meter. [Moduli di coda](queue-modules.md)
- Il test di avvio verifica il limite esatto di `Retry-After`.
  Eseguita esplicitamente, la prova amministrativa ignorata conferma
  che il GET del namespace `sync-queue` restituisce 404 anche con
  l’amministrazione attiva. Le prove del PATCH e della disattivazione
  a caldo restano aperte per questa lacuna.
- Passano quattro riferimenti Java. Revisione con DeepSeek via Claude
  Code `--effort xhigh`. In Rust passano 1.497 test di libreria con
  16 ignorati, 14 test HTTP sync e 9 test runtime-config. In quest’ultima
  suite resta ignorato il test positivo del namespace mancante.

## Verifiche del centosettantaseiesimo incremento

- `dispatch_after_record_removal_releases_the_acquired_lease_without_connecting`
  pubblica un record con il suo owner, acquisisce il lease e rimuove
  il record prima di far partire il tentativo. Il socket resta
  inutilizzato, il lease torna una volta sola e nessuna quota
  o riferimento all’input resta trattenuto. La prova del trasporto
  cancellato conferma la connessione con record presente sullo stesso
  percorso. [Routing del servizio](control-plane-service-routing.md)
- Passa il riferimento Java. Revisione con DeepSeek via Claude Code
  `--effort xhigh`. Formato, diff e dieci regole architetturali
  dichiarate verificati. La suite di libreria con
  `container-deployment-provider,containerd-backend,sync-queue` passa
  1.498 test con 16 ignorati e zero fallimenti.

## Verifiche del centosettantasettesimo incremento

- `abandoned_async_binding_has_one_winner_and_one_publication`
  induce la contesa su un binding esplicitamente recuperabile. Il
  secondo caller resta sospeso senza acquisire risorse e i due
  ricevono un solo nuovo ID.
- `waiting_async_contender_reclaims_key_after_first_queue_rejection`
  esercita un rifiuto 429 reale della coda a capacità piena. Dopo
  il rifiuto e il drenaggio del lavoro già in coda, il caller in
  attesa pubblica un nuovo ID e consegna il proprio input.
- `archival_replay_uses_the_error_state_even_without_error_details`
  verifica ERROR con `error: null` prima e dopo la rimozione del
  record live. Il GET e il replay conservano lo stato dell’esito e
  non provocano un nuovo dispatch. Il test pubblico esistente
  verifica anche la normalizzazione in `UNSPECIFIED_ERROR` del callback
  senza dettagli. [Routing del servizio](control-plane-service-routing.md)
- Passano quattro riferimenti Java. Revisione con DeepSeek via Claude
  Code `--effort xhigh`. Passano formato, controllo del diff e dieci
  regole architetturali dichiarate. La suite di libreria con
  `container-deployment-provider,containerd-backend,sync-queue` passa
  1.501 test con 16 ignorati e zero fallimenti.

## Verifiche del centosettantottesimo incremento

- `backend_error_reaches_the_long_waiter_and_replay_after_a_short_timeout`
  collega un waiter lungo al backend fermo. Il waiter breve riceve
  408 e l’owner resta in attesa. Il 503 del backend e Retry-After
  raggiungono il waiter lungo e il replay con lo stesso ID.
- `remote_refusal_after_short_waiter_timeout_still_settles_the_owner`
  esercita l’errore del peer su loopback con trasporto trattenuto.
  Dopo il 408 locale, il 429 raggiunge l’owner e resta leggibile
  nell’archivio e nel replay, con un solo POST remoto.
- `queue_expiry_is_live_429_archived_200_and_get_retains_the_error`
  osserva due waiter live prima della stessa scadenza. Entrambi
  ricevono il rifiuto di timeout. Il GET conserva `QUEUE_TIMEOUT`
  dopo un callback tardivo. [Replay e waiter](control-plane-replay-waiters.md)
- Passano tre riferimenti Java P05 e il contratto 408 parametrizzato
  in locale e offload. In Rust passano 13 test di idempotenza, 14 test
  sync e i sei test a processo offload su loopback. Passano formato,
  controllo del diff e dieci regole architetturali dichiarate. Revisione
  con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centosettantanovesimo incremento

- `containerd_brackets_ipv6_endpoint_from_a_cni_result` passa
  `fd00::2/64` dal parser CNI al costruttore dell’URL di dispatch
  e verifica le parentesi quadre e la porta. La verifica locale
  si ferma prima della readiness e della pubblicazione della replica.
- `containerd_availability_uses_version_response_on_the_same_open_socket`
  usa la fixture HTTP/2 su socket Unix. Le due RPC `Version` sullo
  stesso listener producono prima `UNAVAILABLE` e poi un esito valido.
  [Runtime containerd](containerd-runtime.md)
- Passano tutti gli 11 test Java di `ContainerdRuntimeAdapterTest`.
  La suite di libreria Rust con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.503 test con 16 ignorati e zero fallimenti. Passano formato,
  controllo del diff e dieci regole architetturali dichiarate. Revisione
  con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centottantesimo incremento

- `containerd_cleanup_retries_saved_cni_del_without_daemon_metadata`
  usa il cleanup del lifecycle con metadati e task assenti nella
  fixture gRPC. Il primo `DEL` fallisce, preserva la ricevuta e
  ferma la pulizia prima delle verifiche di snapshot e lease. Il
  secondo riceve lo stesso ID e il risultato CNI salvato, rimuove
  la ricevuta e completa il tentativo. [Runtime containerd](containerd-runtime.md)
- Passa il riferimento Java isolato. In Rust passano 52 test con
  filtro containerd, con due ignorati. La suite di libreria con
  `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.504 test con 16 ignorati e zero fallimenti. Passano
  formato, controllo del diff e dieci regole architetturali.
  Revisione con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centottantunesimo incremento

- `verify_missing_cni_address`, nel test nativo containerd, fa
  restituire a `ADD` un risultato valido con `ips: []`. Verifica il
  fallimento della registrazione e il `DEL` per lo stesso ID, l’assenza
  di metadati, task, ricevuta e namespace del tentativo fallito, e la
  continuità del dispatch delle due repliche sane. La prova verifica
  anche che il catalogo e i PID delle repliche sane siano invariati.
  [Runtime containerd](containerd-runtime.md)
- Passa il riferimento Java isolato. `product_launch_on_native_daemon`
  passa in locale con containerd 2.2.2, crun 1.8.1 e BusyBox statico.
  La suite di libreria con `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.504 test con 16 ignorati e zero fallimenti. Passano formato,
  controllo del diff e dieci regole architetturali. Revisione con
  DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centottantaduesimo incremento

- `verify_published_startup` esercita il recupero nativo con tre
  task pronti nello stesso namespace containerd. Dopo il riavvio il
  dispatch usa solo la replica pubblicata e ne conserva identità,
  endpoint e PID. L’intento durevole di rimozione viene completato.
  La replica fuori catalogo conserva il PID e i metadati fino alla
  rimozione esplicita da parte della fixture.
  [Runtime containerd](containerd-runtime.md)
- Passa il riferimento Java isolato. `product_launch_on_native_daemon`
  passa in locale. La suite di libreria con
  `container-deployment-provider,containerd-backend,sync-queue`
  passa 1.504 test con 16 ignorati e zero fallimenti. Passano formato,
  controllo del diff e dieci regole architetturali. Revisione con
  DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centottantatreesimo incremento

- `containerd_systemd_scopes_are_distinct_and_survive_catalog_reload`
  usa quattro identità generate dal lifecycle e verifica i percorsi
  systemd emessi nella specifica OCI prima e dopo la riapertura del
  record. Lo scope Rust è legato al tentativo persistito. Un
  tentativo sostitutivo ha un’identità e uno scope nuovi.
- `verify_published_startup` legge via gRPC dal daemon locale la
  specifica OCI memorizzata. Con il driver cgroupfs, il percorso
  e il PID restano invariati dopo il riavvio del control plane.
  [Runtime containerd](containerd-runtime.md)
- Passano gli 11 test Java dell’adattatore, la fixture nativa e
  1.505 test di libreria Rust con 16 ignorati e zero fallimenti.
  Passano formato, controllo del diff e dieci regole architetturali.
  Revisione con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centottantaquattresimo incremento

- `containerd_startup_observation_fault_preserves_catalog_and_extra_attempt`
  riapre un catalogo con una replica desiderata e una eccedente.
  Esercita gli errori su `Version`, metadati e task, l’assenza
  della ricevuta CNI con task Running e la proprietà discordante
  all’ID atteso. In tutti e cinque i casi il dispatch resta chiuso,
  il catalogo e la ricevuta della replica eccedente sono intatti
  e il daemon riceve solo le letture previste.
  [Recupero containerd](containerd-recovery.md)
- Passano quattro esecuzioni Java dei due metodi di riferimento.
  La suite di libreria Rust passa 1.506 test con 16 ignorati e zero
  fallimenti. Passano formato, controllo del diff e dieci regole
  architetturali. Revisione con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centottantacinquesimo incremento

- `verify_multi_replica_delete` usa tre repliche nel daemon containerd
  locale. Con due ricevute CNI indisponibili, tutti i task vengono
  arrestati, la replica centrale viene rimossa e solo gli ID delle
  due repliche agli estremi sono riportati come residui. Invocazione
  e scaling rispondono 409. Il riavvio conserva la pulizia pendente
  e il DELETE ripetuto dopo il ripristino delle ricevute risponde 204.
  La fixture riesegue anche le prove sui guasti al commit.
  [Recupero containerd](containerd-recovery.md)
- Passano il riferimento Java, la prova nativa e 1.506 test di
  libreria Rust con 16 ignorati e zero fallimenti. Passano formato,
  controllo del diff e dieci regole architetturali. Revisione con
  DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centottantaseiesimo incremento

- `verify_failed_start_cleanup` esegue ADD con il bridge CNI reale,
  intercetta `start` nel runtime e fa fallire DEL del bridge. La
  registrazione lascia un intento Cleanup durevole. La riapertura
  riprova DEL con lo stesso token. Dopo lo sblocco del bridge,
  DELETE risponde 204 e la prova verifica la scomparsa delle risorse,
  incluso lo snapshot verificato con `ctr`.
  [Recupero containerd](containerd-recovery.md)
- Passano il riferimento Java, la prova nativa e 1.506 test di
  libreria Rust con 16 ignorati e zero fallimenti. Passano formato,
  controllo del diff e dieci regole architetturali. Revisione con
  DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centottantasettesimo incremento

- `containerd_cleanup_fences_foreign_owner_then_removes_the_exact_attempt_once`
  usa un catalogo su disco e il trasporto gRPC su socket Unix con
  daemon simulato. Il token discordante arresta il rollback d’avvio
  prima di qualsiasi modifica al daemon o alla ricevuta. Con il token
  corretto, DELETE risponde 204 con un solo DEL per la ricevuta e un
  solo Containers/Delete per l’identità esatta. La ricevuta estranea
  resta identica e i metadati corrispondenti rimangono nel daemon.
  [Recupero containerd](containerd-recovery.md)
- Passano i due riferimenti Java. La suite di libreria Rust passa
  1.507 test con 16 ignorati e zero fallimenti. Passano formato,
  controllo del diff e dieci regole architetturali. Revisione con
  DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centottantottesimo incremento

- Passano tre riferimenti Java su selezione del provider containerd,
  schema dei nomi e inventario immagini. Rust usa un identificativo
  per tentativo e il catalogo per conservarlo. L’inventario P2P
  del provider containerd è assente in Rust.
- `containerd_rejects_named_pull_secrets_before_daemon_io` riproduce
  il divario con una fixture gRPC locale. Con zero repliche Rust
  restituisce 201 e salva la funzione. Con una replica raggiunge
  `Transfer` e la fixture risponde con un errore simulato. Il test
  di parità resta ignorato nella suite ordinaria ed è riproducibile
  separatamente. [Recupero containerd](containerd-recovery.md)
- La suite ordinaria Rust passa 1.507 test con 17 ignorati e zero
  fallimenti. Passano formato, controllo del diff e dieci regole
  architetturali. Revisione con DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centottantanovesimo incremento

- `caught_up_rollout_starts_a_fresh_window_if_readiness_regresses`
  osserva uno stallo, il completamento e una nuova regressione allo
  stesso target. `changing_commanded_target_restarts_the_rollout_window_without_readiness_progress`
  cambia il target mentre la readiness è ferma. Entrambi verificano
  l’ultimo nanosecondo utile e l’esatto inizio dello stallo.
- `autoscaler_removes_rollout_history_and_cooldowns_before_name_reuse`
  passa dal worker e dal registry reale. Il giro senza la funzione
  rimuove lo stato. La registrazione con lo stesso nome ottiene una
  nuova generazione, riparte con una finestra intera e può decidere
  subito uno scale-up. La prova si ferma prima della scrittura al
  provider. [Autoscaler](autoscaler.md)
- Passano otto esecuzioni Java. La suite Rust con
  `k8s-deployment-provider,autoscaler,sync-queue` passa 1.502 test
  con 13 ignorati e zero fallimenti. Passano formato, controllo del
  diff e dieci regole architetturali. Revisione con DeepSeek via
  Claude Code `--effort xhigh`.

## Verifiche del centonovantesimo incremento

- `autoscaler_fences_wake_up_and_scale_to_zero_against_live_work`
  usa la fixture Docker e il registro di capacità reale. Mentre il
  salvataggio dello zero è sospeso, il lease della funzione interessata
  viene rifiutato e quello della generazione attiva dell’altra funzione
  viene acquisito. Il completamento del salvataggio riapre il percorso
  di wake-up della funzione portata a zero.
- `autoscaler_restarts_quiet_window_after_load_or_already_zero_target`
  verifica il reset della finestra per ritorno del carico e target
  già a zero, fino al limite esatto dei nuovi 60 secondi. Il test di
  riuso del nome verifica anche il reset del tempo di inattività,
  oltre al cooldown della vecchia generazione. [Autoscaler](autoscaler.md)
- Passano nove riferimenti Java. La suite Rust con
  `container-deployment-provider,autoscaler,sync-queue` passa
  1.504 test con 14 ignorati e zero fallimenti. Passano formato,
  controllo del diff e dieci regole architetturali. Revisione con
  DeepSeek via Claude Code `--effort xhigh`.

## Verifiche del centonovantunesimo incremento

- `autoscaler_restarts_idle_window_after_failed_observations_and_immediate_replacement`
  usa il worker e un servizio Kubernetes su loopback. Un 503 e una
  risposta trattenuta fino al timeout cancellano la finestra scaduta.
  Dopo il primo campione valido, la decisione resta bloccata fino
  all’esatto termine della nuova finestra. La stessa prova verifica
  il riuso del nome fra tick consecutivi tramite registry e capacità
  reali. Il servizio osserva solo richieste GET.
  [Autoscaler](autoscaler.md)
- Passano le sette varianti Java. La suite Rust con
  `k8s-deployment-provider,autoscaler,sync-queue` passa 1.504 test
  con 13 ignorati e zero fallimenti. Passano formato, controllo del
  diff e dieci regole architetturali. La fixture di integrazione è
  sotto `tests/support`. Revisione con DeepSeek via Claude Code
  `--effort xhigh`.

## Verifiche del centonovantaduesimo incremento

- La fixture Kubernetes di resilienza dell’autoscaler riserva 10
  ticket per la funzione dal target nullo e 15 per quella sana.
  Con una replica pronta ciascuna, osserva i rapporti 0,2 e 3 e
  un’unica scrittura di scaling a 3 per la funzione sana. La terza
  funzione con lettura fallita non pubblica una decisione.
- `autoscaler_binds_poll_interval_and_rejects_global_replica_bounds`
  verifica il polling e documenta il divario di binding dei due
  limiti globali Java. Rust rifiuta sia lo zero sia i valori positivi
  da CLI e ambiente anche con autoscaler compilato.
  [Autoscaler](autoscaler.md)
- Passano 13 riferimenti Java. La suite Rust con
  `k8s-deployment-provider,autoscaler,sync-queue` passa 1.505 test
  con 13 ignorati e zero fallimenti. Passano formato, controllo del
  diff e dieci regole architetturali. Revisione con DeepSeek via
  Claude Code `--effort xhigh`.

## Verifiche del centonovantatreesimo incremento

- `managed_dispatch_does_not_fall_back_to_an_explicit_endpoint` osserva
  503 `RUNTIME_HANDLER_SATURATED` e zero richieste all’endpoint
  alternativo quando la funzione gestita è senza repliche. Con lo
  stesso provider configurato e lo stesso endpoint, una funzione
  EXTERNAL invoca il backend una volta. Una nuova registrazione
  DEPLOYMENT senza provider ora riceve 503.
- I test esistenti di `lifecycle_capacity` verificano input originale,
  metadati e filtri sugli header nel POST ricevuto dal runtime.
  [Dispatch del control plane](control-plane-dispatch.md)
- Passano 3 riferimenti Java, 2 test di `lifecycle_capacity` e i 40
  contratti M1. La suite Rust con
  `k8s-deployment-provider,autoscaler,sync-queue` passa 1.506 test
  con 13 ignorati e zero fallimenti. Passano formato, controllo del
  diff e dieci regole architetturali. Revisione del caso con DeepSeek
  via Claude Code `--effort xhigh`.

## Verifiche del centonovantaquattresimo incremento

- `timeout_retires_connections_stalled_before_headers_or_during_body`
  esercita una risposta senza header e header 200 o 500 con corpo
  sospeso. I tre casi restituiscono 504 `EXTERNAL_TIMEOUT` e la
  durata configurata. Il backend osserva un solo POST e la chiusura
  del socket. Il pool libera la connessione e la funzione recupera
  la quota di concorrenza. [Dispatch del control plane](control-plane-dispatch.md#timeout-del-trasporto-http)
- Passano 7 esecuzioni Java di `ExternalDispatcherTimeoutTest`, 11
  test Rust di lifecycle HTTP e 8 di trasporto. La suite Rust con
  `k8s-deployment-provider,autoscaler,sync-queue` passa 1.506 test
  con 13 ignorati e zero fallimenti. Passano formato, controllo del
  diff e dieci regole architetturali.
- Passano anche tutte le 8 esecuzioni Java di
  `DirectManagedDispatchTest`. Nei casi Rust equivalenti, la
  scadenza dell’attesa di rilascio Docker restituisce lo stesso 503
  del percorso senza repliche. Il test di attribuzione ora confronta
  due HTTP 503 con e senza ricevuta correlata e lo stesso
  `Retry-After: 2` conservato anche al replay. Il profilo Rust
  `forecasting,offload-profile-api,async-queue,sync-queue` passa
  1.565 test con 16 ignorati e zero fallimenti.
  La revisione con DeepSeek via Claude Code `--effort xhigh` ha
  controllato la distinzione fra deadline del chiamante e della
  funzione e il confronto fra ricevuta valida e assente al replay.

## Verifiche del centonovantacinquesimo incremento

- `managed_error_answer_survives_evidence_after_the_http_deadline`
  attende che il dispatch abbia ricevuto il 500 e iniziato la
  verifica della ricevuta. La ricevuta arriva oltre il termine
  HTTP. Il chiamante riceve il 502 con l’errore originale e
  l’attribuzione del nodo. Revisione del caso con DeepSeek via
  Claude Code `--effort xhigh`.
  [Dispatch del control plane](control-plane-dispatch.md#ricevuta-della-replica-dopo-il-termine-http)
- Il riferimento Java isolato ha restituito 504 due volte.
  L’intera classe ha passato 8 test.
  [Issue Java #359](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/359)
- Passano 1.566 test con `forecasting,offload-profile-api,async-queue,sync-queue`,
  16 ignorati e zero fallimenti. Passano formato, controllo del
  diff e dieci regole architetturali.

## Verifiche del centonovantaseiesimo incremento

- `managed_connection_refusal_returns_unsent_one_shot_replica`
  chiude il listener della replica già adottata e riserva la porta
  senza metterla in ascolto. Il tentativo fallisce in connessione
  con 502 `EXTERNAL_ERROR`. Il provider può riacquisire subito
  la stessa replica senza ricevuta. Riaperto il listener, un nuovo
  ID raggiunge il runtime con un solo POST. Revisione con DeepSeek
  via Claude Code `--effort xhigh`.
  [Dispatch del control plane](control-plane-dispatch.md)
- Il riferimento Java isolato passa. Il profilo Rust
  `forecasting,offload-profile-api,async-queue,sync-queue` passa
  1.567 test con 16 ignorati e zero fallimenti. Passano formato,
  controllo del diff e dieci regole architetturali.

## Verifiche del centonovantasettesimo incremento

- `retry_hint_is_only_set_for_unmarked_429_and_503` copre le cinque
  varianti Java al confine del dispatch. I 429 e 503 senza marker
  producono un termine monotono, anche con una data HTTP. Le due
  varianti marcate conservano l’header applicativo e tengono vuoto
  il campo interno di retry. La prova API verifica un solo POST
  per risultato marcato. Revisione con DeepSeek via Claude Code
  `--effort xhigh`. [Dispatch del control plane](control-plane-dispatch.md)
- Passano il riferimento Java, 16 test della suite Rust dei retry
  e 1.436 test della libreria core, con 13 ignorati e zero
  fallimenti. Passano formato, controllo del diff e dieci regole
  architetturali.

## Verifiche del centonovantottesimo incremento

- `managed_retry_dispatches_original_envelope_without_mutating_the_catalog`
  attraversa il router, il provider Kubernetes e lo scheduler dei
  retry. La replica riceve due POST con body identico, ID e trace
  invariati e tentativi 1 e 2. La chiave compare solo al primo
  invio. L’endpoint alternativo resta inutilizzato. La risposta
  marcata 201 risulta cold start nell’archivio. Il catalogo e la
  vista della funzione rimangono identici dopo il dispatch.
  Revisione con DeepSeek via Claude Code `--effort xhigh`.
  [Dispatch del control plane](control-plane-dispatch.md#retry-verso-la-replica-scoperta)
- Passano 8 test Java della classe `DirectManagedDispatchTest`.
  Il profilo Rust `k8s-deployment-provider,autoscaler,sync-queue`
  passa 1.508 test con 13 ignorati e zero fallimenti. Passano
  formato, controllo del diff e dieci regole architetturali.

## Verifiche del centonovantanovesimo incremento

- `managed_body_timeout_and_dispatch_cancellation_release_one_replica_lease`
  attende gli header della risposta prima di far scadere o cancellare
  il dispatch. Ogni variante rilascia un solo posto e il runtime
  osserva una chiusura TCP. La diagnosi in suite ha osservato sia
  EOF sia reset. Revisione con DeepSeek via Claude Code
  `--effort xhigh`.
  [Dispatch del control plane](control-plane-dispatch.md#cancellazione-del-dispatch-gestito)
- Il metodo Java isolato ha fallito due volte prima che MockWebServer
  vedesse il POST. Passano gli otto test della classe.
  [Issue Java #360](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/360)
- Passa `LocalDispatcherLoggingTest` in Java. L’evento LOCAL correlato
  resta da portare in Rust. [Lacuna di logging](control-plane-dispatch.md#correlazione-nel-logging-del-dispatch-local)
- La suite Rust `k8s-deployment-provider,autoscaler,sync-queue`
  passa 1.509 test con 13 ignorati e zero fallimenti. Passano 11
  test di lifecycle HTTP, 8 di trasporto, il formato, il controllo
  del diff e dieci regole architetturali.
- I due riproduttori Kubernetes esclusi dalla suite confermano il
  rifiuto prematuro sotto raffica e il PUT a uno con target remoto
  pari a dieci. [Residui di readiness](control-plane-wake-up.md)

## Verifiche del duecentesimo incremento

- `binary_kubernetes_one_hundred_callers_share_the_held_wake_up`
  è attivo nella suite ordinaria. Il chiamante con budget HTTP breve
  riceve 408 e gli altri 99 aspettano il probe condiviso. Il test
  distingue la lettura iniziale, il GET dopo l’unico PUT e il probe
  di readiness. I 99 follower ricevono l’esito di successo.
- Le invocazioni già ammesse possono aspettare un permesso del
  catalogo entro la deadline del risveglio. Scadenza, generazione e
  necessità della scrittura vengono ricontrollate prima della
  pubblicazione del comando. Gli otto permessi e il drain dei
  worker già ammessi restano i confini della coda. Revisione con
  DeepSeek via Claude Code `--effort xhigh`.
  [Readiness del control plane](control-plane-wake-up.md#raffica-durante-la-readiness)
- Passano 2 riferimenti Java. Il profilo Rust
  `k8s-deployment-provider,autoscaler,sync-queue` passa 1.509 test
  di libreria e 32 test del binario catalogo, con 13 e 7 ignorati
  rispettivamente e zero fallimenti. Passano formato, controllo del
  diff e dieci regole architetturali.
- Il riproduttore Rust del target osservato soltanto in Kubernetes
  resta escluso dalla suite ordinaria. In Java, con un target
  remoto positivo il wake-up attende la readiness senza chiedere
  uno scale-up o sostituire l’intento locale.
  [Caso del target remoto](control-plane-wake-up.md#target-più-alto-osservato-soltanto-su-kubernetes)

## Verifiche del duecentunesimo incremento

- Il wake-up con un target Kubernetes già positivo attende la
  readiness sulla generazione corrente. Il riproduttore con dieci
  repliche remote passa nella suite ordinaria con zero PUT, intento
  locale a zero e un solo POST dopo la readiness. Se il target remoto
  torna a zero, solo una nuova invocazione chiede di portarlo a uno.
  Resta verificata la precedenza dello scale manuale concorrente.
  [Readiness del control plane](control-plane-wake-up.md#target-più-alto-osservato-soltanto-su-kubernetes)
- Nel test del binario con riavvio e catalogo recuperato, GET
  `/v1/functions` restituisce EXTERNAL, LOCAL e DEPLOYMENT con
  modalità richieste ed effettive. Solo la funzione gestita espone
  il backend Kubernetes. [API del control plane](control-plane-api.md)
- Con revisione DeepSeek via Claude Code `--effort xhigh`, passano
  i riferimenti Java su target remoto e lista mista. Il profilo Rust
  `k8s-deployment-provider,autoscaler,sync-queue` passa 1.509 test
  di libreria e 34 del binario catalogo, con 13 e 6 ignorati
  rispettivamente e zero fallimenti. Compilano Kubernetes senza
  autoscaler e Docker con autoscaler e coda sincrona. Passano
  formato, controllo del diff e dieci regole architetturali.

## Verifiche del duecentoduesimo incremento

- Il binario Rust su runtime a thread singolo continua a servire
  un'invocazione LOCAL mentre la fixture Kubernetes trattiene, a turno,
  le risposte delle cinque operazioni di lifecycle. Il test Java di
  riferimento passa. Nel profilo
  `k8s-deployment-provider,autoscaler,sync-queue` passano 35 test del
  binario catalogo, con 6 ignorati e zero fallimenti. Passa separatamente
  il test di registrazione con salvataggio durevole sospeso.
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Passano formato, controllo del diff e dieci regole architetturali.
  [Contratti API](control-plane-api.md)

## Verifiche del duecentotreesimo incremento

- Una singola richiesta al router produce due tentativi HTTP (503 e 200)
  e un arrivo nella finestra forecasting della funzione. Il test passa
  con dispatch diretto e coda sincrona. Il profilo `forecasting,sync-queue`
  passa 1.485 test di libreria, con 13 ignorati e zero fallimenti.
- Passano i due riferimenti Java su registrazione e retry. Passa il test
  Rust del 201 con corpo della registrazione. L'indipendenza da una
  seconda lettura del catalogo è verificata nel codice del router.
  [Contratti API](control-plane-api.md)

## Verifiche del duecentoquattresimo incremento

- Il riferimento Java sulla copertura OpenAPI passa. Il controllo Rust
  delle dichiarazioni Axum riconoscibili e la fixture negativa passano
  nella suite degli strumenti di architettura. Passano anche quattro
  test HTTP Rust nel profilo `build-metadata,runtime-config`.
- Revisione di retry e OpenAPI con DeepSeek via Claude Code
  `--effort xhigh`. Il controllo delle dichiarazioni riusa un parser
  presente negli strumenti di sviluppo. [Perimetro e comandi](../../architecture/source-rules.md#dichiarazioni-http-e-openapi)


## Verifiche del duecentocinquesimo incremento

- Il riferimento Java sull'aumento di quota passa. In Rust, il rilascio
  della generazione sostituita conserva l'esecuzione e i byte addebitati
  alla nuova. Con `runtime-config` passano 83 test selezionati di
  `invocation`, compresa la nuova prova, con zero fallimenti.
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  [Contratti di capacità](runtime-capacity.md)

## Verifiche del duecentoseiesimo incremento

- Due prove Rust al confine del router coprono tre casi Java verificati.
  Il PATCH resta pendente mentre il cambio è sospeso prima
  dell'attivazione, poi risponde 200 con nuova strategia e revisione.
  Con 10.001 prenotazioni il motore rifiuta il cambio e il router
  risponde 503. Lo snapshot, l'epoch e tutte le prenotazioni sono
  preservati.
- Revisione con DeepSeek via Claude Code `--effort xhigh`.
  Con `runtime-config,async-queue,sync-queue` passano 1.499 test di
  libreria e 9 test HTTP runtime-config, con 13 e 1 ignorati
  rispettivamente e zero fallimenti. Passano formato, controllo del
  diff e dieci regole architetturali. Il test ignorato dell'API
  runtime-config è quello del namespace `sync-queue`.
  [Contratti di configurazione a caldo](runtime-config.md)

## Verifiche del duecentosettesimo incremento

- Quattro nuove prove del codec Rust verificano il limite condiviso
  delle collezioni nei frame sync, syncAck e gossip, il conteggio
  degli header interni del gossip di membership e l'incarnazione
  massima. Il controllo Java dell'annidamento usa il codec generico.
- Il test esistente del poller serve 12 peer in gruppi di quattro
  e copre il rilascio degli slot richiesto dal test Java di fan-out.
- Passano 9 casi Java e, con `p2p-discovery`, 150 test Rust selezionati
  con 9 ignorati e zero fallimenti. Passano formato, controllo del
  diff e dieci regole architetturali. Revisione del codec con DeepSeek
  via Claude Code `--effort xhigh`.
  [Contratti P2P](p2p-wire-transport.md)

## Verifiche del duecentottesimo incremento

- Il writer Rust salva in YAML un peer confermato e conserva il
  suggerimento precedente prima della scadenza. Alla scadenza
  virtuale rimuove solo il suggerimento in un flush periodico.
- Su due processi Rust, un peer con RTT misurato sopra 0,0001 ms
  resta inattivo per latenza. Il PATCH amministrativo rimuove la
  soglia e il roster rende lo stesso peer selezionabile.
- Passano i due riferimenti Java. Con `p2p-discovery` passano
  151 test Rust selezionati di libreria, con 9 ignorati, e 10
  prove a processo, senza fallimenti. Passano formato, controllo
  del diff e dieci regole architetturali. Revisione con DeepSeek
  via Claude Code `--effort xhigh`.
  [Membership](p2p-membership.md) · [Amministrazione](p2p-administration.md)

## Verifiche del duecentonovesimo incremento

- Il PATCH P2P risponde 200 con l'override applicato quando il
  pool di scrittura è occupato. Il file rimane identico fino al
  rilascio del pool. Il writer salva durante l'esecuzione ordinaria,
  prima della chiusura del servizio.
- Lo stesso reader locale applica subito tutte le otto maschere di
  condivisione. Il ciclo di raccolta sostituisce una categoria funzioni
  sovradimensionata con `LIMIT_EXCEEDED` e dati null. La route HTTP
  locale e la risposta ai peer concordano anche sulle categorie
  immagini e risorse, che conservano i dati.
- Passano 3 riferimenti Java e 154 test Rust selezionati con
  `p2p-discovery`, con 9 ignorati e zero fallimenti. Passano formato,
  controllo del diff e dieci regole architetturali. Revisione con
  DeepSeek via Claude Code `--effort xhigh`.
  [Membership](p2p-membership.md) · [Informazioni dei nodi](p2p-node-information.md)

## Verifiche del duecentodecimo incremento

- Abilitando la condivisione delle immagini a metà intervallo,
  il collector immagini pubblica il proprio campione. Funzioni e
  risorse conservano i campioni e si aggiornano al tick previsto.
- Il collector usa due lease reali, il limite effettivo e, nel
  profilo con coda, due prenotazioni. Dopo la deregistrazione,
  il nome scompare dalle viste del catalogo e del carico mentre
  le lease precedenti sono ancora attive.
- Passano 2 riferimenti Java. Con `p2p-discovery,sync-queue`
  passano 155 test Rust selezionati, con 9 ignorati. Con
  `p2p-discovery` passano 32 test mirati, con 1 ignorato.
  Zero fallimenti in entrambi i profili. Revisione con DeepSeek
  via Claude Code `--effort xhigh`.
  [Informazioni dei nodi](p2p-node-information.md)

## Verifiche del duecentoundicesimo incremento

- Il poller trattiene quattro richieste applicative. Dopo
  l'esclusione e la riattivazione via API di un peer, la sua vecchia
  risposta libera il posto per il quinto peer. La vista del peer
  riattivato resta `NOT_RECEIVED` fino a una risposta fresca del
  round successivo. Il poller Rust possiede un client per tutta
  la sua vita. La sostituzione del trasporto sullo stesso exchange
  è specifica dell'API Java.
- Su due binari locali il ricevitore mostra la funzione pubblicata
  dall'altro nodo con tutte e tre le categorie locali disabilitate.
- Passano 2 riferimenti Java. Con `p2p-discovery` passano 156
  test Rust selezionati, con 9 ignorati, e 11 prove a processo,
  senza fallimenti. Passano formato, controllo del diff e dieci
  regole architetturali. Revisione con DeepSeek via Claude Code
  `--effort xhigh`.
  [Informazioni dei nodi](p2p-node-information.md)

## Verifiche del duecentododicesimo incremento

- Con la fixture Kubernetes locale, la categoria immagini disabilitata
  lascia il backend inattivo. Una richiesta trattenuta raggiunge
  `TIMEOUT`. Una successiva risposta della vecchia attivazione
  arriva prima del proprio timeout e viene scartata. Il collector
  avvia il nuovo campione dopo il rientro di quello precedente
  e pubblica solo l'inventario fresco.
- Nel profilo offload composto, un errore di identità dopo il bind
  lascia riutilizzabile la stessa porta P2P nel runtime ancora
  in esecuzione. Il file di stato conferma che la membership
  aveva completato il bind iniziale.
- Passano 2 riferimenti Java, 157 test Rust selezionati con
  `p2p-discovery,k8s-deployment-provider` (9 ignorati) e la prova
  mirata di avvio nel profilo offload composto. Zero fallimenti.
  Revisione con DeepSeek via Claude Code `--effort xhigh`.
  [Membership](p2p-membership.md) · [Informazioni dei nodi](p2p-node-information.md)

## Verifiche del duecentotredicesimo incremento

- Il collector distingue un catalogo sano e vuoto da un catalogo
  in fail-closed. Un guasto dopo il rename produce `NO_CATALOG`.
  La memoria disponibile mantiene le risorse parziali; quando
  viene meno anche quella fonte, il collector restituisce
  `NO_MEASUREMENTS`. La categoria immagini restituisce
  `NO_PROVIDER` se il provider è assente.
- Una gerarchia cgroup v2 di prova conserva lo zero letto da
  `memory.current` come numero JSON. Il collector Rust espone
  `environmentCpuRatio` a null, mentre Java include la misura
  quando la fonte la rende disponibile. Quel punto resta aperto.
- Passano 2 riferimenti Java e 158 test Rust selezionati con
  `p2p-discovery`, con 9 ignorati e zero fallimenti. Passano
  il check della build, il formato, il controllo del diff e
  dieci regole architetturali. Revisione con DeepSeek via
  Claude Code `--effort xhigh`.
  [Informazioni dei nodi](p2p-node-information.md)

## Verifiche del duecentoquattordicesimo incremento

- Tre binari su loopback verificano la pubblicazione verso un
  ricevitore con tutte le condivisioni locali disabilitate. Le due
  fixture Kubernetes forniscono immagini distinte. La vista remota
  contiene funzioni registrate via HTTP e, per un nodo, una richiesta
  in esecuzione e una in coda. La memoria esatta è verificata nel
  test separato con cgroup controllato.
- Il ricevitore osserva la cancellazione dal catalogo e dal carico
  e la disattivazione delle immagini di un solo mittente. Dopo
  l'isolamento riceve una funzione registrata durante la pausa,
  oltre all'inventario del mittente ancora eleggibile.
- Passano il riferimento Java e 12 prove Rust a processo con
  `p2p-discovery,k8s-deployment-provider,async-queue`, senza
  fallimenti. Revisione tramite Claude Code e DeepSeek
  `--effort xhigh`.
  [Informazioni dei nodi](p2p-node-information.md)

## Verifiche del duecentoquindicesimo incremento

- Tre riferimenti Java coprono le provision consecutive, la
  conservazione di un Deployment esistente dopo un errore 422
  nella creazione del Service e la riconciliazione delle repliche
  da uno a zero e poi a un target positivo.
- Due prove Rust verificano gli stessi invarianti mediante le
  richieste effettive verso una fixture Kubernetes su loopback.
  La suite del resource manager passa con 38 test, senza
  fallimenti o casi ignorati. Passano formato, controllo del diff
  e dieci regole architetturali. Revisione tramite Claude Code
  e DeepSeek `--effort xhigh`.
  [Lifecycle delle risorse Kubernetes](kubernetes-resource-lifecycle.md)

## Verifiche del duecentosedicesimo incremento

- Chiuse quattro voci del provider Kubernetes. Una lista iniziale
  vuota e un nome sconosciuto impediscono il dispatch. Due
  MODIFIED consecutivi lasciano disponibile solo l’ultimo endpoint.
  La cancellazione dell’ultimo EndpointSlice ritira il dispatch
  e azzera la readiness, con il Deployment ancora a una replica
  pronta. Il primo reconcile adotta subito l’endpoint iniziale.
- Passano cinque riferimenti Java. Il filtro del provider Rust
  completa 59 prove su loopback, con una ignorata. Passano formato,
  controllo del diff e dieci regole architetturali. Revisione
  tramite Claude Code e DeepSeek `--effort xhigh`.
- L’esecuzione separata del test ignorato riproduce lo scostamento
  noto. La route restituisce HTTP 200 con `desiredReplicas: 9`
  da una generazione ormai sostituita. Resta aperto anche il caso
  sulla visibilità della readiness durante il ritiro del backend.
  [Provider Kubernetes](kubernetes-provider.md) · [Deployment](control-plane-deployment.md)

## Verifiche del duecentodiciassettesimo incremento

- Il DELETE dell’ultimo EndpointSlice passa per il watch su
  loopback. Il test campiona il pool e il conteggio usato da
  `replica_status` dopo la rimozione dell’endpoint e prima
  della fine del refresh. Osserva dispatch indisponibile e
  readiness zero. Il campione usa un punto d’osservazione
  compilato solo nei test.
- Passa il riferimento Java. Con `k8s-deployment-provider` e
  filtro `--lib kubernetes` passano 389 prove Rust, con una
  ignorata già documentata. Passano dieci controlli architetturali.
  Revisione tramite Claude Code e DeepSeek `--effort xhigh`.
- La mutazione che elimina la pubblicazione anticipata rende
  il test rosso con conteggio 1 invece di 0. La stessa prova
  torna verde dopo il ripristino del sorgente.
  [Provider Kubernetes](kubernetes-provider.md)

## Verifiche del duecentodiciottesimo incremento

- Due registrazioni EXTERNAL via router HTTP competono per il
  budget BUDGETED. Le prove usano lease reali, il registro dei
  timer della generazione e un orologio esplicito per il ciclo
  del governor. Con budget 10 e 20 i grant sono 5/5 e 10/10.
  Con budget 16 e pesi 4/1 i grant sono 13/3. I gauge via
  Prometheus riportano i grant e l’ammissione li fa rispettare.
- Per il rallentamento, al tasso Java i grant passano da 6/6
  a 5/6. A budget saturo passano da 12/12 a 9/15. I tempi di
  servizio iniettati pari a 20 e 600 ms rappresentano campioni
  controllati nel registro dei timer.
- Passano 7 riferimenti Java con `async-queue`, 26 prove Rust
  del filtro `--lib concurrency` e 5 prove di integrazione
  `m3_concurrency_control` con entrambe le code e il governor.
  Passano dieci controlli architetturali. Revisione tramite
  Claude Code e DeepSeek `--effort xhigh`.
- Pubblicando ogni domanda senza l’allocazione comune, il
  controllo negativo ottiene 9/9 a fronte del budget 10 e
  fallisce sul totale. Entrambe le prove mirate passano dopo
  il ripristino.
  [Controllo della concorrenza](concurrency-control.md)

## Verifiche del duecentodiciannovesimo incremento

- Con 80 richieste accodate via router per funzione, due cicli
  SOJOURN partono da 50 ms di servizio e 60 ms end-to-end.
  A parità di profondità, slot occupati, campioni di servizio
  e numero di esiti, il solo aumento del tempo end-to-end
  aumenta il limite. La prova copre anche campioni di successi
  dopo retry misti a timeout senza tentativo osservato.
- Le richieste accodate sono reali. I campioni di quel confronto
  sono immessi direttamente nel registro dei timer. Le prove
  HTTP separate verificano che un retry riuscito produca un
  solo campione terminale che include l’attesa del retry e che
  la scadenza in coda alimenti solo i timer terminali.
- Passano 2 riferimenti Java, 27 prove Rust del filtro
  `--lib concurrency`, 7 prove HTTP dei timer e 2 prove
  di retry riuscito, con entrambe le code e il governor.
  Passano dieci controlli architetturali. Revisione tramite
  Claude Code e DeepSeek `--effort xhigh`.
  [Controllo della concorrenza](concurrency-control.md)

- Sostituendo l’osservazione end-to-end con quella di servizio,
  il controllo negativo produce due limiti uguali. La prova
  torna verde dopo il ripristino.
- Per forecasting passano anche i tre riferimenti Java
  selezionati su parametri e cambio modello e le tre prove
  Rust a processo con `forecasting,runtime-config`. La prova
  di avvio verifica ora entrambi gli input Java. Le prove
  Rust del cambio modello restano aperte.
  [Forecasting e configurazione](forecasting-api.md)

## Verifiche del duecentoventesimo incremento

- Con la stessa query e otto finestre, il router di configurazione
  passa da Holt ad ARI ed EWMA. Dopo il cambio del trend Holt
  a 0,1, un PATCH con i valori iniziali ripristina la snapshot
  del namespace e il valore di previsione. I valori Holt e ARI
  coincidono esattamente con l’oracolo Java sui nanosecondi
  della query. L’EWMA corrisponde alla media attesa.
- Le query concorrenti usano l’orologio di prova come barriera.
  La query sospesa dopo la selezione continua con ARI(1) mentre
  il provider passa a Oracle, EWMA o ARI(64). Un’altra query
  sospesa dopo l’acquisizione dello storico lascia registrare
  arrivi per due funzioni. L’originale conserva la sua previsione
  e le successive vedono i nuovi dati.
- Passano sei invocazioni JUnit, 30 prove Rust del filtro
  `--lib forecast`, la verifica HTTP amministrativa sul normale
  AppState e dieci regole architetturali. Revisione tramite
  Claude Code e DeepSeek `--effort xhigh`.
  [Forecasting e configurazione](forecasting-api.md)

## Verifiche del duecentoventunesimo incremento

- Con la configurazione omessa, il binario invia al socket
  Engine simulato il limite di 256 MiB e omette `MemorySwap`.
  L’allocatore Rust restituisce mille porte distinte attraverso
  quattro worker che aprono socket TCP su loopback.
- Su Docker Engine 28.5.2 rootless isolato, un tentativo con
  nome già occupato preserva l’ID e l’etichetta del container
  in esecuzione. Sei avvii sovrapposti pubblicano sei porte
  distinte confermate dall’inventario. Java usa `busybox:1.36`
  e Rust un’immagine BusyBox locale identificata per ID.
- Passano quattro riferimenti Java senza casi saltati, due
  prove dell’allocatore Rust, due prove del binario con socket
  simulato, due prove Rust su Engine reale e dieci controlli
  architetturali. Revisione tramite Claude Code e DeepSeek
  `--effort xhigh`. Il daemon isolato e i suoi dati temporanei
  sono stati rimossi dopo le prove.
  [Adattatori Docker](docker-adapters.md)

## Verifiche del duecentoventiduesimo incremento

- I deployment ripristinati senza backend restano nel catalogo.
  Letture delle repliche e invocazioni ricevono 409 senza
  contattare Kubernetes. Un target assente riceve 404 al
  confine HTTP. Un target già acquisito e poi sostituito fa
  terminare il vecchio risveglio con target indisponibile.
- Al recupero, una funzione HPA con target zero non interroga
  il provider durante l’invocazione. Una funzione INTERNAL
  con target uno verifica la readiness una volta e rimane
  invocabile senza altre letture. Nessuna delle due scala.
  Le prove esistenti verificano anche la scadenza della
  readiness e il fallback dopo un GET fallito.
- Passano nove invocazioni JUnit, 67 prove Rust del provider
  (una ignorata già documentata), tre prove del binario e
  dieci controlli architetturali. Il test di pubblicazione
  dei ticket di retry usa il contatore comune e passa anche
  nel profilo con la sola coda asincrona. Revisione tramite
  Claude Code e DeepSeek `--effort xhigh`.
  [Risveglio dei deployment](control-plane-wake-up.md)

## Verifiche del duecentoventitreesimo incremento

- Dopo due aggiornamenti falliti per ciascun tipo, i retry identici
  riapplicano solo l’ultimo timeout e l’ultimo target di scala senza
  salvare di nuovo il catalogo. Il riavvio e la nuova registrazione
  conservano soltanto i valori persistiti per la rispettiva generazione.
- Dopo un DELETE con errore di salvataggio e di riconciliazione,
  un’invocazione riceve 409 senza chiamare Kubernetes. Resta aperto
  il caso DELETE con errore prima di qualsiasi rimozione del provider.
- Passano cinque riferimenti JUnit, 42 prove Rust con
  `async-queue,autoscaler,k8s-deployment-provider` (una ignorata già
  documentata) e dieci controlli architetturali. Revisione tramite
  Claude Code e DeepSeek `--effort xhigh`.
  [Catalogo](catalog-lifecycle.md) · [Risveglio](control-plane-wake-up.md)

## Verifiche del duecentoventiquattresimo incremento

- La riconciliazione Kubernetes Java riceve 50.000 ms e lascia il
  Deployment a 30.000 ms. La riproduzione Fabric8 su loopback sulla
  revisione censita termina con una sola asserzione fallita.
  [Issue Java #361](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/361)
- Rust corregge la divergenza con una patch strategica per nome del
  container e delle sole variabili di timeout, protetta da
  `resourceVersion`. La correzione usa il builder esistente come fonte
  dei valori. Un timeout del gestore assente dallo spec non autorizza
  a cancellare una variabile già presente. Un conflitto resta un errore
  di riconciliazione e segue il recupero del catalogo esistente.
  [Lifecycle Kubernetes](kubernetes-resource-lifecycle.md)
- Passano 399 prove Rust con filtro `--lib kubernetes` (una ignorata),
  35 prove di `--test catalog_restart` (sei ignorate) e dieci regole
  architetturali. Profilo `async-queue,autoscaler,k8s-deployment-provider`,
  API Kubernetes simulata su loopback. Revisione circoscritta tramite
  Claude Code e DeepSeek `--effort xhigh`.
- Passano le tre invocazioni JUnit di riferimento per pubblicazione,
  rimozione e chiusura del risveglio. Restano aperti il confronto con
  le transizioni Rust e la prova API sul drain Docker prima del DELETE
  fisico. [Risveglio](control-plane-wake-up.md) · [Catalogo](catalog-lifecycle.md)

## Verifiche del duecentoventicinquesimo incremento

- Prima della correzione, dopo il DELETE l’invocazione Rust restava
  sospesa sul GET Kubernetes anche quando il catalogo aveva ritirato la
  funzione. Il test di regressione scade senza che la fixture rilasci
  il GET. Il ritiro della generazione ora chiude un canale Tokio creato
  solo in presenza di waiter. La stessa sezione critica protegge la
  pubblicazione, il ritiro e la pulizia dell’ultimo waiter.
- Le prove del binario confermano che DELETE e SIGTERM chiudono il
  socket del probe. Dopo DELETE il vecchio chiamante riceve
  `DEPLOYMENT_WAKE_UP_TARGET_UNAVAILABLE` prima della registrazione
  sostitutiva. Il rilascio tardivo di una risposta positiva della
  generazione precedente non scala la sostituzione.
- Tre invocazioni JUnit di riferimento, 35 prove del binario nella suite
  `catalog_restart` (sei ignorate), cinque prove Rust con filtro
  `--lib wake_up` e dieci regole architetturali. Verificata anche la
  compilazione di core, Kubernetes senza autoscaler e Docker con
  `async-queue,autoscaler`. [Risveglio dei deployment](control-plane-wake-up.md)
- La revisione con Claude Code e DeepSeek `--effort xhigh` ha controllato
  l’ordine tra ritiro e rilascio del waiter. Il canale usa la chiusura
  come segnale persistente e non invia valori. Il rilascio rimuove il
  mittente solo quando, sotto lo stesso lock, non restano ricevitori
  per la generazione corrente.
- La prova Docker esistente passa al confine del provider. Conserva
  l’identità della replica con drain scaduto e la rimuove soltanto dopo
  il rilascio. Resta aperto il confronto al confine del catalogo.
  [Catalogo](catalog-lifecycle.md)

## Verifiche del duecentoventiseiesimo incremento

- Dopo la scadenza del drain Docker one-shot, il DELETE restituiva 500 e
  ripubblicava una funzione che il provider aveva già bloccato. Ora il
  router risponde `409 FUNCTION_REMOVAL_PENDING` a DELETE, PATCH, PUT,
  invocazioni e registrazioni omonime finché la replica è occupata. Un
  nuovo DELETE dopo il rilascio rimuove l’ID originale e restituisce 204.
  La rimozione in attesa usa il marcatore locale già previsto dal catalogo.
  Il record durevole non cambia finché la rimozione non si completa.
- Un record Docker con modalità effettiva DEPLOYMENT e uno spec EXTERNAL
  poteva interrompere l’avvio al salvataggio finale. Ora quel record resta
  indisponibile senza contatti con Engine, mentre la funzione sana è
  servita. Un catalogo legacy con modalità omessa continua a recuperare
  la replica come DEPLOYMENT.
- Passano quattro riferimenti JUnit, 145 test Rust Docker con Engine
  simulato (cinque ignorati), undici prove Rust mirate all’identità di
  recupero Kubernetes/containerd e dieci regole architetturali. Entrambe
  le correzioni sono state revisionate tramite Claude Code e DeepSeek
  `--effort xhigh`. [Catalogo e lifecycle](catalog-lifecycle.md)

## Verifiche del duecentoventisettesimo incremento

- Un risveglio accodato mentre la funzione è ancora attiva viene
  rivalidato dopo il DELETE che lo precede. Nessuna scrittura di scala
  raggiunge il provider e i contatori restano a zero. La sostituzione
  con lo stesso nome può scalare a uno. La chiusura rifiuta con `Closed`
  un risveglio presentato dopo l’inizio dello shutdown.
- Corretta localmente l’[issue Rust #4](https://github.com/Nanofaas/nanofaas-control-plane-rust/issues/4).
  La lettura delle repliche controlla sotto lock la generazione al ritorno
  da Kubernetes. Il GET della generazione ritirata restituisce un errore
  senza conteggi e il GET successivo vede la replica della sostituzione.
  La regressione entra nella suite ordinaria.
- I test di avvio verificano la selezione esplicita di containerd e la
  precedenza della CLI. Per la registrazione e il recupero nei profili
  con un solo provider valgono le prove native e su loopback già
  documentate. Passano cinque riferimenti JUnit, 44 prove del lifecycle
  Kubernetes e tre test di configurazione containerd. La prova della
  coda passa 15 volte. Passano dieci controlli architetturali. Revisione
  tramite Claude Code e DeepSeek `--effort xhigh`.
  [Deployment](control-plane-deployment.md)

## Verifiche del duecentoventottesimo incremento

- Dopo una nuova registrazione con lo stesso nome, la route
  amministrativa offload mostrava ancora il piano della generazione
  precedente. Ora `activePlan` si espone solo quando tutte le sue
  generazioni corrispondono allo stesso snapshot del catalogo riportato
  nella risposta. La regressione esercita status HTTP e routing su un
  piano V1 degradato con tre repliche desiderate e una pronta.
- Con una replica occupata, la fixture Engine conserva quella replica
  con il limite configurato di 512 MiB, chiude le ammissioni e non crea
  container per la seconda funzione prima della ricevuta `RELEASED`.
  Il picco ricostruito dal log Engine è due repliche. Resta la differenza
  sul rilascio anticipato della replica inattiva quando il drain fallisce.
- Passano due riferimenti JUnit per questo incremento e quattro per il
  gruppo successivo su stop, riavvio e recupero degli epoch. Passano
  66 prove Docker lifecycle su fixture (cinque ignorate), la compilazione
  del profilo pubblico one-shot Docker e dieci regole architetturali.
  Revisione tramite Claude Code e DeepSeek `--effort xhigh`.
  [Transizioni offload](offload-transition-cluster.md)

## Verifiche del duecentoventinovesimo incremento

- Lo shutdown chiude la pubblicazione offload in modo definitivo per
  l’owner corrente, prima di attendere le operazioni già in corso.
  Un freeze V2 bloccato viene scartato prima dell’asta e il chiamante
  riceve `FAILED`. Un’attivazione V2 bloccata alla readiness termina
  con `FAILED` senza pubblicare e il drain pulisce la replica acquisita.
- Il tick V1 si ferma prima dell’asta, sia quando lo stop arriva prima
  del freeze sia quando il freeze è già in corso. Il successore
  prepara la finestra successiva e riusa la replica registrata. Resta
  aperta la cancellazione immediata di un’asta V1 già in rete.
- Durante il drain del catch-up lo status mostra `busy=true`. Se il
  drain fallisce, un unico aggiornamento rende visibili `FAILED` e
  `busy=false`. Il test verifica assenza di nuovo freeze e di mutazioni
  Docker prima del rilascio fisico.
- Passano quattro riferimenti JUnit, 67 prove Docker lifecycle su
  fixture (quattro ignorate), la build pubblica one-shot Docker e dieci
  controlli architetturali. Revisione tramite Claude Code e DeepSeek
  `--effort xhigh`. [Offload](offload-transition-cluster.md) · [Timing V1](offload-timing.md)

## Verifiche del duecentotrentesimo incremento

- Lo stop interrompe l’attesa del peer durante l’asta V1. La prova
  verifica la chiusura del canale prima della scadenza, l’evento
  `CANCELLED` e il rifiuto di un HELLO del vecchio epoch anche
  sul nuovo canale. L’owner continua a gestire il drain delle
  eventuali repliche acquisite.
- La PUT che abilita lo scheduler V1 riceve 409 durante una
  preparazione manuale e lascia intatta la revisione. Lo stesso
  corpo viene accettato dopo il termine della preparazione.
  La richiesta a 19 campioni dopo il prepare continua a fallire
  per mancata qualificazione.
- Passano quattro riferimenti JUnit mirati, 69 prove Rust Docker
  lifecycle su fixture con due ignorate, 132 test selezionati dal
  filtro Rust `offload`, la verifica del profilo pubblico one-shot
  Docker e dieci regole architetturali. Revisione tramite Claude Code
  e DeepSeek `--effort xhigh`.
  Resta aperto l’ordine di riavvio del caso V2 con freeze in corso.
  [Timing V1](offload-timing.md) · [Protocolli e riavvio](offload-epoch-protocol.md)

## Verifiche del duecentotrentunesimo incremento

- La prima attivazione V2 riceve 409 durante una preparazione
  manuale concorrente. Dopo il fallimento della preparazione, un
  nuovo tentativo è necessario e completa l’epoch precedente.
- Se l’attivazione ottiene per prima l’ammissione, il prepare
  concorrente riceve 409 prima del freeze. La disconnessione
  del chiamante lascia l’owner in carica e un altro chiamante
  riceve lo stesso risultato con un solo probe di readiness e
  un solo evento `PREPARED`. Il router usa il permesso esistente
  per ammettere la prima richiesta, poi legge il ticket per
  condividere l’esito. L’owner conserva l’attivazione.
- Passano due riferimenti JUnit mirati, 132 test Rust del gruppo
  offload con zero fallimenti e zero ignorati, il profilo
  pubblico one-shot Docker e dieci regole architetturali. Revisione
  con Claude Code e DeepSeek `--effort xhigh`.
  [Operazioni offload](offload-transition-cluster.md)

## Verifiche del duecentotrentaduesimo incremento

- Il dispatcher LOCAL emette `dispatch-local` con ID esecuzione,
  trace quando presente, funzione e tentativo. I valori vengono
  presi dalla singola invocazione e il payload resta fuori dal log.
  Il nuovo encoder riusa Serde e il formato UTC già presente.
  La copia del corpus corrisponde byte per byte alla fixture
  Java. La prova confronta gli oggetti decodificati di tutti e
  cinque i casi.
- Per osservare il nuovo evento sul binario, impostare
  `NANOFAAS_LOG_LEVEL=DEBUG` e, per JSON su stdout,
  `NANOFAAS_LOG_FORMAT=json`. Il nome di servizio predefinito è
  `control-plane` e si può cambiare con `NANOFAAS_LOG_SERVICE`.
  La configurazione e l’encoder sono collegati al dispatcher LOCAL.
  I log del lifecycle delle funzioni e della coda hanno ancora
  asserzioni aperte.
- La prova di wake-up ora verifica tutti e quattro i casi del
  metodo Java parametrizzato. Il profilo Kubernetes conferma la
  readiness iniziale di INTERNAL con un GET Deployment. Il core
  di test usa la vista degli EndpointSlice già pronta. Dopo
  l’inizializzazione, nessuno dei quattro casi richiede nuove
  chiamate Kubernetes.
- Passano 1.457 test Rust della libreria core con 14 ignorati, 11
  test della suite LOCAL, 11 esecuzioni JUnit mirate e la prova
  di wake-up con Kubernetes, autoscaler e sync queue. Passano
  anche il check del profilo pubblico one-shot con runtime-config
  e dieci regole architetturali. DeepSeek su Claude Code `--effort xhigh` ha
  rivisto l’escaping JSON e l’asserzione di wake-up.
  [Dispatch](control-plane-dispatch.md) · [Logging](shared-runtime-contracts.md) · [Wake-up](control-plane-wake-up.md)

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --lib console_log
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --test local_dispatch local_dispatch_logs
cargo test --locked --offline --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue \
  -p nanofaas-control-plane --lib ineligible_invocations_skip_kubernetes_wake_up
```

## Verifiche del duecentotrentatreesimo incremento

- I log INFO delle modifiche amministrative riusano l’encoder
  esistente. Il PATCH registra una modifica applicata o il
  completamento di un aggiornamento pendente. Un PATCH
  identico già applicato e un rifiuto restano silenziosi. Il
  PUT registra il target accettato, anche quando coincide
  con quello corrente, come nel riferimento Java.
- Il catalogo restituisce l’esito che distingue applicazione e
  assenza di modifiche. I log vengono emessi nei percorsi HTTP
  riusciti, fuori dai lock del catalogo e dei provider.
- I test del binario verificano tutti e cinque i separatori nel
  nome della funzione su PATCH in testo e JSON e U+2028 nel
  PUT JSON con una fixture Docker Engine. Passano 1.457 test
  Rust core con 14 ignorati, 15 test di riavvio del catalogo
  con cinque ignorati, il test Docker mirato, 30 JUnit, il
  check del profilo Kubernetes e dieci regole architetturali.
  Proposta iniziale con Claude Code e DeepSeek `--effort xhigh`.
  [Contratto del log](shared-protocol.md#logging)

```sh
cargo test --locked --offline --no-default-features \
  -p nanofaas-control-plane --test catalog_restart function_patch_logs_only_the_applied_update_as_one_record
cargo test --locked --offline --no-default-features \
  --features container-deployment-provider -p nanofaas-control-plane \
  --test catalog_restart binary_docker_replica_target_logs_only_accepted_requests
```

## Verifiche del duecentotrentaquattresimo incremento

- I moduli di coda emettono a livello INFO `QUEUED`,
  `DISPATCH`, `EXPIRED` e `REMOVED` tramite l’encoder
  esistente. La coda usa gli identificatori di esecuzione,
  tentativo e funzione del ticket. Il trace è condiviso
  con il proprietario dell’esecuzione, anche nei retry.
  Un identificatore di processo delimita i tempi monotoni.
- `DISPATCH` indica la consegna tentata dal worker. Le
  scritture si svolgono fuori dai lock del motore e del
  record di invocazione. Un dispatch può apparire prima
  della riga `QUEUED`, quindi la prova confronta le coppie
  per identità e tempo monotono. `NANOFAAS_LOG_LEVEL=WARN`
  esclude gli eventi INFO.
- La fixture offload verifica sei coppie sulla stessa
  superficie HTTP, tre per origine. Passano entrambe le
  esecuzioni JUnit, 1.593 test della suite Rust con code
  e offload con 14 ignorati, i check dei profili e dieci
  regole architetturali. DeepSeek su Claude Code
  `--effort xhigh` ha rivisto l’ordine e la proprietà
  del contesto.
- La fixture di processo ora legge stdout e stderr mentre
  il server è in esecuzione. La prova Kubernetes con 2.000
  invocazioni a caldo aveva riempito la pipe di stdout e
  ora passa mantenendo attivi i log INFO.
  [Isolamento della coda](offload-transition-cluster.md#ingress-code-e-prove-di-cluster)

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,offload-profile-api,async-queue,sync-queue \
  -p nanofaas-control-plane --lib offload_queue_logs_correlate_local_and_neighbor_attempts
cargo test --locked --offline --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue \
  -p nanofaas-control-plane --test catalog_restart binary_kubernetes_warm_invocations_do_not_repeat_readiness_checks
```

## Verifiche del duecentotrentacinquesimo incremento

- Un peer reale riceve il ping su loopback e tace. Il roster
  passa da RTT assente a 1.000 ms, il timeout configurato, e
  indica il peer come inattivo per latenza. Membership e
  coordinate restano intatte e i pong successivi riattivano il
  peer. La prova usa il clock reale per lasciare ai socket il
  loro normale ordine di avanzamento.
- Passano 159 test Rust P2P con nove ignorati, quattro ripetizioni
  isolate della nuova prova, nove test Java `LatencyMonitorTest`
  e dieci regole architetturali. Revisione del disegno con Claude
  Code e DeepSeek `--effort xhigh`.
  [Misure P2P](p2p-selection.md)

```sh
cargo test --locked --offline --no-default-features \
  --features p2p-discovery -p nanofaas-control-plane --lib p2p
```

## Verifiche del duecentotrentaseiesimo incremento

- Il port riproduce l’avviso di persistenza P2P con errori
  reali su un file temporaneo. La prova osserva tre tentativi
  falliti, un salvataggio riuscito, due nuovi tentativi falliti
  e un secondo recupero. Verifica su stderr che ci sia un avviso
  per ciascuna sequenza. Il writer riceve la funzione di
  salvataggio come argomento per osservare ogni tentativo.
  In produzione usa lo stesso file e lo stesso pool bloccante.
- Passano 160 test Rust P2P con nove ignorati, il riferimento
  JUnit e dieci regole architetturali. Revisione del disegno
  con Claude Code e DeepSeek `--effort xhigh`.
  [Persistenza P2P](p2p-membership.md)

```sh
cargo test --locked --offline --no-default-features \
  --features p2p-discovery -p nanofaas-control-plane \
  --lib persistence_warns_once_per_failure_streak_and_rearms_after_success
```

## Verifiche del duecentotrentasettesimo incremento

- Con la condivisione P2P delle immagini attiva, il collector
  può leggere la cache dal provider Docker configurato, tramite
  Engine o CLI. Lo snapshot conserva gli ID privi di tag e ha
  scope `local-engine`. I due adattatori hanno un limite di
  300 KiB, rispettano la scadenza del collector e distinguono
  `TIMEOUT`, `LIMIT_EXCEEDED` e `BACKEND_ERROR`. Il riferimento
  Java usa il codice generico per i fallimenti del comando CLI.
- Passano sette fixture Rust dell’inventario, quattro prove del
  collector Kubernetes, il test nativo Rust e quattro JUnit,
  inclusa l’integrazione Docker. Le prove native usano Docker
  28.5.2 rootless sullo stesso socket Unix locale e sulla stessa
  immagine importata da un tar. Entrambe rimuovono i propri alias.
  Passano i check dei
  profili core, Docker, Docker+P2P e Kubernetes+P2P e dieci
  regole architetturali. Proposta iniziale con Claude Code e
  DeepSeek `--effort xhigh`.
  [Adattatori Docker](docker-adapters.md)

```sh
cargo test --locked --offline --no-default-features \
  --features container-deployment-provider,p2p-discovery \
  -p nanofaas-control-plane --lib image_inventory
cargo test --locked --offline --no-default-features \
  --features k8s-deployment-provider,p2p-discovery \
  -p nanofaas-control-plane --lib p2p_node_collector
# Per la prova nativa, esportare DOCKER_HOST e
# NANOFAAS_TEST_DOCKER_SOCKET per lo stesso daemon isolato.
# NANOFAAS_TEST_DOCKER_IMAGE deve essere uno SHA di un’immagine locale.
cargo test --locked --offline --no-default-features \
  --features container-deployment-provider,p2p-discovery \
  -p nanofaas-control-plane \
  --lib image_inventory_engine_and_cli_report_the_same_native_image_after_tagging -- --ignored
```

## Verifiche del duecentotrentottesimo incremento

- Il binario Rust viene avviato due volte con kubeconfig e
  API Kubernetes isolati. Quando il namespace della validazione è
  impostato a soli spazi, il POST del Pod usa il contesto kubeconfig
  anche con un `POD_NAMESPACE` diverso. Senza namespace nel
  kubeconfig o nell’ambiente, usa `default`.
- La fixture risponde 409 per arrestare la registrazione
  al confine della validazione. Controlla che l’unica
  richiesta sia un POST del Pod con l’immagine richiesta.
  Passano la prova di processo Rust e i due metodi JUnit.
  DeepSeek via Claude Code `--effort xhigh` ha rivisto
  l’isolamento delle variabili e la registrazione delle richieste
  senza una risposta programmata. La fixture registra la
  richiesta prima di scegliere la risposta.
  [Validazione delle immagini Kubernetes](kubernetes-image-validation.md)

```sh
cargo test --locked --offline --no-default-features \
  --features k8s-deployment-provider -p nanofaas-control-plane \
  --test catalog_restart binary_image_validation_uses_the_client_namespace_then_default
```

## Verifiche del duecentotrentanovesimo incremento

- La commutazione Holt → ARI usa le quattro finestre concluse
  del riferimento Java. La query successiva restituisce 5
  richieste al secondo dalla stessa cronologia e con lo stesso
  clock. Una query acquisita prima del cambio conserva Holt.
- Passano le due verifiche Rust di commutazione del forecast
  e il metodo JUnit. La proposta di DeepSeek via Claude Code
  `--effort xhigh` è stata adattata per lasciare fermi
  generazione e clock durante il cambio, così il valore ARI
  deve provenire dalle quattro finestre originali.
  [Finestre osservate e modelli](forecasting-observations.md)

```sh
cargo test --locked --offline --no-default-features \
  --features forecasting,runtime-config -p nanofaas-control-plane \
  --lib switching_
```

## Verifiche del duecentoquarantesimo incremento

- Il client usato dall’offload applica all’uscita la stessa
  selezione dell’ingresso. La rivaluta sul membro confermato
  quando il comando esce dalla coda, prima di codificarlo.
  Se lo rifiuta, restituisce `NotFound` e libera subito il
  permesso. I ping si basano sulla membership confermata.
- Su due servizi reali il PUT EXCLUDED rimuove l’endpoint dal
  roster di un solo nodo. Una richiesta differita verso il
  peer escluso è rifiutata. Quella nel verso opposto scade
  senza raggiungere l’handler del nodo che esclude. Con AUTO
  e un nuovo annuncio i due client tornano operativi. Una
  prova distinta verifica il rifiuto dopo LEFT.
- Passano 166 test Rust P2P con nove ignorati nel profilo
  offload one-shot, il test one-shot con Docker simulato e
  quattro JUnit sull’esclusione. DeepSeek via Claude Code
  `--effort xhigh` ha rivisto i due confini. Il controllo
  sulla coda locale copre anche il cambio di modalità dopo
  l’accodamento, prima del lavoro sul socket.
  [Trasporto applicativo](p2p-wire-transport.md)

```sh
cargo test --locked --offline --no-default-features \
  --features offload-runtime-preview -p nanofaas-control-plane --lib p2p
cargo test --locked --offline --no-default-features \
  --features offload-runtime-preview -p nanofaas-control-plane \
  --lib docker_one_shot_freezes_uploaded_profile_and_app_forecast
```

## Verifiche del duecentoquarantunesimo incremento

- Il governor riusa le letture delle repliche dei provider
  già collegati a `AppState`. Il ciclo ha fino a otto letture
  concorrenti e un secondo per lettura. Una lettura indisponibile
  lascia in vigore la decisione della funzione. Il conteggio
  viene richiesto per la generazione campionata e una decisione
  tardiva non può scrivere sulla generazione sostituita.
- La fixture Kubernetes osserva un GET bloccato per una
  funzione e tre endpoint pronti per l’altra. Il socket
  bloccato si chiude. La seconda funzione riceve limite 6
  con target 2 e tetto 8. Passano i tre JUnit del governor,
  38 prove Rust del lifecycle gestito, quattro prove HTTP
  nel profilo sync, cinque con entrambe le code e dieci
  regole architetturali. Le prove mirate confermano anche
  l’allocazione comune BUDGETED e la stima SOJOURN. Passano
  i check del governor con Docker, containerd e
  senza provider. DeepSeek ha rivisto via Claude Code
  `--effort xhigh` il confine e la concorrenza delle letture.
  [Governance della concorrenza](concurrency-control.md#wiring-governor-e-limiti-del-porting)
- Le due prove Rust di attribuzione terminale passano su
  loopback, inclusi successo, errore e replay. Passano anche
  le tre esecuzioni Java di errore attribuito e 408. La
  worktree rispetta l’accettazione dell’[issue #3](https://github.com/Nanofaas/nanofaas-control-plane-rust/issues/3)
  sul 200 iniziale e sul replay. Il 408 emesso prima della
  prova terminale del nodo resta un caso distinto.
  [Attesa del chiamante](control-plane-replay-waiters.md)

```sh
cargo test --locked --offline --no-default-features \
  --features k8s-deployment-provider,concurrency-control,sync-queue \
  -p nanofaas-control-plane --lib managed_lifecycle
cargo test --locked --offline --no-default-features \
  --features k8s-deployment-provider,concurrency-control,sync-queue \
  -p nanofaas-control-plane --test m3_concurrency_control
cargo test --locked --offline --no-default-features \
  --features concurrency-control,async-queue,sync-queue \
  -p nanofaas-control-plane --test m3_concurrency_control
```

## Verifiche del duecentoquarantaduesimo incremento

- Con otto GET periodici Kubernetes ancora aperti, la route
  di gestione completa il nono GET e restituisce conteggi
  2/2. La fixture osserva le richieste sul filo e verifica
  che nessuna delle otto connessioni sia scaduta prima
  della risposta di gestione.
- Con PATCH e PUT pendenti, tre rifiuti 403 durante DELETE
  mantengono il catalogo e i valori desiderati. D23
  risponde 409 ai retry delle mutazioni senza ulteriori
  scritture Kubernetes o sostituzioni del catalogo. Dopo
  il recupero del provider, un nuovo DELETE risponde 204.
- La fixture nativa containerd conserva PID, stato e
  generazione dopo un errore del catalogo prima del
  rename. Un lease già detenuto continua a saturare il
  limite di uno. Dopo il suo rilascio, il router serve
  un’altra invocazione con l’identità originale. La fixture
  usa un daemon, una rete e un cgroup locali isolati e
  richiede BusyBox statico.
  [Prova nativa delegata](../../../tools/containerd-transport-probe/README.md#riavvio-del-daemon-con-cgroup-delegato)
- Passano 40 test Rust di lifecycle gestito, quattro
  riferimenti JUnit di rollback e priorità e dieci regole
  architetturali. DeepSeek ha rivisto le fixture tramite
  Claude Code `--effort xhigh`.
  [Lifecycle del catalogo](catalog-lifecycle.md)
  [Osservazioni del provider](control-plane-deployment.md)

```sh
cargo test --locked --offline --no-default-features \
  --features k8s-deployment-provider,concurrency-control,sync-queue \
  -p nanofaas-control-plane --lib managed_lifecycle
```

## Verifiche del duecentoquarantatreesimo incremento

- Il successore risponde mentre il freeze del vecchio
  owner è ancora sospeso. Dopo il rilascio, il vecchio
  prepare termina con `PREPARATION_STOPPED`, le rotte
  restano chiuse e il successore pubblica soltanto
  dopo un prepare proprio.
- Due repliche occupate da 512 MiB restano installate
  dopo il tentativo di trasferimento fallito. L’altra
  funzione cresce dopo il rilascio delle due ricevute e
  la rimozione delle repliche precedenti. Con una sola
  replica occupata, la fixture verifica anche che la
  replica inattiva possa essere rimossa prima.
- Docker e l’owner della capacità verificano entrambi
  la scadenza di preparazione sotto i rispettivi lock
  prima di aprire l’ammissione. Una pubblicazione valida
  conserva la scadenza della route e il relativo periodo
  di grazia. Se la generazione è già ritirata dal registro
  della capacità, la pubblicazione fallisce e il catalogo
  richiude l’ammissione Docker, come verifica
  `docker_one_shot_provider_is_repaused_when_capacity_rejects_publication`.
  Passano 131 prove Rust con filtro offload,
  le prove mirate sui due lock, quattro riferimenti Java
  e dieci regole architetturali. DeepSeek ha rivisto le
  asserzioni e i confini via Claude Code `--effort xhigh`.
  [Protocolli epoch](offload-epoch-protocol.md)
  [Transizioni offload](offload-transition-cluster.md)
  [Ownership delle repliche](replica-ownership.md)

```sh
cargo test --locked --offline --no-default-features \
  --features offload-runtime-preview -p nanofaas-control-plane --lib offload_
cargo test --locked --offline --no-default-features \
  --features offload-runtime-preview -p nanofaas-control-plane \
  --lib docker_one_shot_cannot_transfer_slots_until_dispatched_work_releases
```

## Verifiche del duecentoquarantaquattresimo incremento

- Tre runtime con TCP locale verificano discovery, RTT, ricezione dei due
  cataloghi e richiesta applicativa con mittente confermato. I due nodi
  osservatori distinguono l’isolamento dalla partenza volontaria. Il nodo
  rientra allo stesso indirizzo pubblicizzato con handler e override conservati.
  Il fan-out generico è verificato da una prova separata a tre nodi.
  [Amministrazione P2P](p2p-administration.md)
- Passano 164 test con filtro P2P, nove sono ignorati. Passano entrambi i
  riferimenti Java a tre nodi e i controlli architetturali. DeepSeek ha
  rivisto le asserzioni di lifecycle via Claude Code `--effort xhigh`.

```sh
cargo test --locked --offline --no-default-features \
  --features p2p-discovery -p nanofaas-control-plane --lib p2p
```

## Verifiche del duecentoquarantacinquesimo incremento

- La fixture della raccolta P2P riproduce lo zero CPU e memoria e i null
  delle misure indisponibili. Usa file cgroup v2 controllati. Il binario
  eseguito su loopback in uno scope systemd utente con `CPUQuota=50%`
  restituisce CPU null al primo campione e una misura positiva sotto carico
  al campione successivo. La metrica misura l’uso in relazione alla quota,
  quindi può raggiungere 1 sotto saturazione.
- Passano 165 prove Rust P2P, il JUnit di riferimento e 10 regole
  architetturali. Il binario con la feature `p2p-discovery` compila.
  La successiva revisione DeepSeek via Claude Code `--effort xhigh` ha
  portato a coprire i campioni a metà periodo e il riuso del percorso
  cgroup con un nuovo file di statistiche. La prima richiesta, ancora
  pendente quando è arrivata la revisione mirata, è stata terminata.
  [Fonte CPU e perimetro di piattaforma](p2p-node-information.md#fonte-della-misura-cpu)

```sh
cargo test --locked --offline --no-default-features \
  --features p2p-discovery -p nanofaas-control-plane --lib p2p
cargo check --locked --offline --no-default-features \
  --features p2p-discovery -p nanofaas-control-plane --bins
```

## Verifiche del duecentoquarantaseiesimo incremento

- Dopo il ritiro dell’inbox delle aste, una richiesta sullo stesso topic
  riceve un rifiuto e la vecchia coda resta vuota. Pubblicato il successore,
  un nuovo invio TCP raggiunge soltanto quello e il mittente riceve la sua
  risposta. La prova schedulata già esistente verifica anche il ritiro di
  una consegna trattenuta dall’owner precedente.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto le asserzioni.
  La prova TCP locale esercita la sostituzione tra richieste.
  Il controllo d’identità del canale sotto guardia di lettura è stato
  esaminato nel codice. L’interleaving durante la copia del payload
  manca di una prova deterministica.
- Passano 168 prove Rust con filtro P2P, la prova schedulata eseguita
  separatamente e il riferimento JUnit. [Trasporto P2P](p2p-wire-transport.md)

```sh
cargo test --locked --offline --no-default-features \
  --features offload-runtime-preview -p nanofaas-control-plane --lib p2p
cargo test --locked --offline --no-default-features \
  --features offload-runtime-preview -p nanofaas-control-plane \
  --lib v2_scheduled_packets_use_the_selected_peer_application_channel
```

## Verifiche del duecentoquarantasettesimo incremento

- L’oracolo Java distingue il `TIMEOUT` iniettato nel record dal percorso
  reale `maxLifetime`. Con lavoro locale ancora in corso, Java archivia e
  conclude il waiter prima del rilascio della lease. Le prove Rust fanno
  la stessa osservazione su un socket attivo. Il nuovo scostamento
  riguarda il campo di stato dell’esito archiviato, `error` in Java e
  `timeout` in Rust, con `EXECUTION_EXPIRED` in entrambi.
- Passano 11 prove Rust sulla scadenza amministrativa, l’oracolo Java,
  i quattro riferimenti Java su timeout e drenaggio e i tre riferimenti
  sul 408. DeepSeek ha rivisto le asserzioni di ownership e l’uso della
  fixture Java via Claude Code `--effort xhigh`. [Conclusione e rilascio](control-plane-completion.md#scadenza-amministrativa-e-rilascio-del-trasporto)

```sh
cargo test --locked --offline --no-default-features \
  --features offload-runtime-preview,ordinary-offload-preview \
  -p nanofaas-control-plane --lib administrative_expiry
```

## Verifiche del duecentoquarantottesimo incremento

- Con il secondo tentativo ancora in corso, il waiter Java riceve 408 con
  il nodo già confermato dal primo. Il 408 Rust conserva l’ID di esecuzione
  e omette il nodo. Nei due runtime il waiter lungo riceve il risultato
  del secondo tentativo e il replay riusa lo stesso ID senza un nuovo POST.
- DeepSeek via Claude Code `--effort xhigh` ha rivisto l’origine della prova
  di esecuzione e le asserzioni di retry e replay. Passano l’oracolo e cinque
  riferimenti JUnit, 133 prove Rust con filtro offload, 72 con filtro retry
  e 10 regole architetturali. [Timeout dei chiamanti](control-plane-replay-waiters.md#attribuzione-durante-un-retry)

```sh
cargo test --locked --offline --no-default-features \
  --features offload-runtime-preview,ordinary-offload-preview \
  -p nanofaas-control-plane --lib waiter_timeout_during_managed_retry_reports_the_last_confirmed_node
```

## Verifica trasversale dei riferimenti e delle suite

- La rigenerazione dalla revisione Java fissata coincide con 547 sorgenti
  e 2.676 metodi. Tutti i 547 file analizzati coincidono byte per byte con
  i blob Git della revisione. Lo SHA-256 di `java-cases.tsv` è
  `4f0a34104fa2e7505c6841e777c85b1ec34da95f84cc3b71ad05329c1bbb1621`.
  Il controllo nominale trova tutti i riferimenti. In 34
  gruppi omonimi usa anche la classe. Nove coppie classe e metodo ricorrono
  in due moduli e richiedono anche il modulo. Le fixture temporanee
  confermano il rifiuto di un riferimento assente, di uno privato del modulo
  o della classe richiesta e di una chiave d’inventario duplicata.
- Il workspace Rust core passa 1.983 verifiche con 31 ignorate. La suite
  di libreria della composizione pubblica Docker con code, P2P, forecasting
  e offload passa 1.721 verifiche con 16 ignorate. Nei profili separati
  passano 403 prove filtrate Kubernetes e 58 containerd con 3 ignorate.
- Nella stessa composizione pubblica Docker passano anche 53 prove di
  integrazione, con 25 per la coda asincrona, 15 per la coda sincrona,
  11 per P2P e 2 per offload. La prima
  esecuzione si fermava al probe della CLI Docker prima di poter esercitare
  le route. I fixture interessati impostano ora un adattatore esplicito che
  accetta soltanto `version`. Un comando operativo fallisce. La prova copre
  la composizione del binario e i flussi HTTP locali. Le prove del provider
  restano distinte. DeepSeek ha rivisto anche questo perimetro con
  `--effort xhigh`. Il workspace core è stato rieseguito dopo la correzione.
- Su JDK 25 sono state rieseguite entrambe le suite SDK della revisione
  fissata. Passano 158 casi Java e 98 Java Lite. Ciascuna delle due factory
  di saturazione genera 12 esecuzioni. I file dei due SDK e i sorgenti di
  prova nella copia temporanea coincidono con i blob Git della revisione.
  Questi numeri non espandono i 95 metodi parametrizzati dell’intero inventario.
- Il controllo completo delle dipendenze passa 2.501 grafi Cargo su
  Linux x86_64 e le 11 fixture dedicate. Passano le 10 regole sorgente.
  L’analisi sorgente riporta 11.576 riferimenti irrisolti nel perimetro
  descritto dal [contratto architetturale](../../architecture/README.md).
- DeepSeek via Claude Code `--effort xhigh` ha rivisto i criteri del controllo.
  Resta una voce parziale per i
  [payload annidati arbitrari](offload-transition-cluster.md),
  rinviati fino a un requisito operativo di importazione dei profili Java.
- PATCH e PUT restituiscono 409 finché la lease one-shot mantiene il
  controllo. Dopo il rilascio, il PATCH può aggiornare il catalogo.
  Le prove confrontano anche le richieste al provider prima e dopo
  il rifiuto. [Prova di ownership](replica-ownership.md#rifiuti-http-con-piano-one-shot-pubblicato)
- I 404 e 405 generati dal router restituiscono i codici e i messaggi JSON
  Java. Rust conserva `Allow` e la propria semantica degli status per
  `OPTIONS` e `Accept`. [Prove HTTP](control-plane-api.md)
- La feature pubblica `p2p-discovery` espone l’API di messaggistica Rust
  da `AppState::peer_messaging()`. I test coprono invio unidirezionale,
  broadcast, selezione del roster all’esecuzione, conteggio dei
  destinatari in presenza di errori, sottoscrizioni e chiusura del
  servizio. Passano 16 casi Java, 172 prove Rust nella composizione con
  offload e il probe TCP delle buste Rust–Java. DeepSeek ha confrontato
  il conteggio e i tempi di fan-out con Java.
  [Trasporto P2P](p2p-wire-transport.md) · [Prova a tre nodi](p2p-administration.md)
- Il 408 durante un retry gestito espone ora il nodo già verificato dal
  tentativo precedente. Passano 4 casi JUnit, 133 prove Rust con filtro
  offload (una ignorata), 72 con filtro retry, 14 nella suite core
  `retry_callback` e 10 regole sorgente. [Timeout dei chiamanti](control-plane-replay-waiters.md#attribuzione-durante-un-retry)
- Nella conclusione terminale il 408 può leggere l’attribuzione dall’esito
  già archiviato. La prova deterministica distingue record attivo, esito
  trattenuto ed esito scartato o scaduto. DeepSeek via Claude Code
  `--effort xhigh` ha rivisto le garanzie di retention. [Caso limite del 408](control-plane-replay-waiters.md#attribuzione-durante-un-retry)
- Il namespace amministrativo `sync-queue` usa lo snapshot del modulo per
  lettura, validazione e PATCH. Passano 7 casi Java, 50 prove HTTP Rust con
  entrambe le code, 21 con la sola coda sincrona, 5 nel core amministrativo
  e 10 regole sorgente. [Scheda delle code](queue-modules.md#sync-queue--syncqueueruntimeconfigautoconfigurationtest)
- La prova HTTP di disattivazione a caldo verifica che il lavoro già
  ammesso e il retry terminino con successo. Verifica anche una
  nuova invocazione dopo la riattivazione. Passano 16 test nella suite
  sincrona con runtime-config ed entrambe le code.
  [Lifecycle della coda sincrona](queue-modules.md#sync-queue--syncqueueruntimelifecycletest)
- `maxLifetime` ora produce `error` con `EXECUTION_EXPIRED` e il messaggio
  della revisione Java. DeepSeek via Claude Code `--effort xhigh` ha
  proposto il riuso del costruttore dell’errore. Passano 4 casi JUnit,
  12 prove Rust di scadenza, 39 delle code, 27 di idempotenza e callback
  nel core e 10 regole sorgente. [Scadenza e rilascio](control-plane-completion.md#scadenza-amministrativa-e-rilascio-del-trasporto)
- Con containerd configurato, il probe di registrazione fallito restituisce
  `503 SERVICE_UNAVAILABLE`. Un Transfer RPC dell’immagine fallito restituisce
  `503 IMAGE_REGISTRY_UNAVAILABLE`. La classificazione è limitata a queste
  due operazioni di registrazione. Il core senza provider ora usa
  lo stesso errore di disponibilità del provider.
  Passano 16 casi Java, 58 prove Rust containerd con 3 ignorate, 14 prove
  di registro core, il controllo dei codici Kubernetes e 10 regole sorgente.
  DeepSeek via Claude Code `--effort xhigh` ha rivisto le due fasi.
  [API del control plane](control-plane-api.md) · [Scheda containerd](containerd-recovery.md)
- Il pull di registrazione Docker Engine e Docker/Podman CLI restituisce
  `503 IMAGE_REGISTRY_UNAVAILABLE` quando Engine segnala un errore della
  richiesta di pull o il comando `pull` termina con esito negativo. I
  fixture verificano l’assenza di risorse e scritture, il retry Engine e
  l’ispezione negativa CLI. L’overlay di deployment documenta il 503 di
  registrazione. Passano 3 casi JUnit, 147 prove Rust Docker con 6
  ignorate, 51 prove CLI e la composizione OpenAPI core e con provider.
  DeepSeek via Claude Code `--effort xhigh` ha rivisto i confini tra
  le due operazioni. [Scheda Docker](docker-adapters.md)
- Il GET delle repliche ha un budget totale di 5 s, verificato con il
  provider Kubernetes simulato. Il fixture verifica annullamento della
  richiesta attiva e un retry riuscito entro il budget. Passano 26 casi
  JUnit dello snapshot, 4 casi Rust con filtro `replica_route`, 403 con
  filtro `kubernetes` e il controllo OpenAPI con provider.
  DeepSeek via Claude Code `--effort xhigh` ha rivisto scadenza e annullamento.
  Il limite si applica al confine HTTP per preservare i budget degli altri
  chiamanti. [Scheda deployment](control-plane-deployment.md#provider-che-non-invia-intestazioni)

```sh
python3 tools/java-oracles/verify_test_port_inventory.py
sh scripts/check_architecture.sh target/architecture-test-port
cargo test --workspace --locked --offline --no-fail-fast
cargo test --locked --offline --no-default-features \
  --features build-metadata,runtime-config,async-queue,sync-queue,concurrency-control,autoscaler,p2p-discovery,container-deployment-provider,forecasting,forecasting-wasm,offload \
  -p nanofaas-control-plane --lib
cargo test --locked --offline --no-default-features \
  --features build-metadata,runtime-config,async-queue,sync-queue,concurrency-control,autoscaler,p2p-discovery,container-deployment-provider,forecasting,forecasting-wasm,offload \
  -p nanofaas-control-plane --test m3_async_queue --test m3_sync_queue \
  --test p2p_membership_process --test offload_runtime_process
cargo test --locked --offline --no-default-features \
  --features k8s-deployment-provider,async-queue,sync-queue,concurrency-control \
  -p nanofaas-control-plane --lib kubernetes
cargo test --locked --offline --no-default-features \
  --features containerd-deployment-provider,async-queue,sync-queue,concurrency-control \
  -p nanofaas-control-plane --lib containerd
```

Nella copia temporanea Java con Gradle e JDK 25:

```sh
./gradlew --offline -PjavaVersion=25 :sdks:java:test --rerun :sdks:java-lite:test --rerun
```

## Prove escluse dall’esecuzione core predefinita

Tutti i 31 test ignorati dal workspace core passano in esecuzioni
esplicite locali. I conteggi del workspace e delle esecuzioni esplicite
restano distinti.

| Gruppo | Esito dell’esecuzione locale |
| --- | --- |
| CLI e control plane a processo | 2 passati dopo la build del binario core. |
| Offload ordinario a processo | 9 passati con il binario `offload,async-queue,sync-queue`. [Comandi](offload-dispatch.md#contatori-prometheus-di-offload) |
| Interoperabilità P2P Java/Rust | 9 passati con JDK 25 e la classpath del riferimento fissato. Le probe di membership riservano stdout agli eventi e usano una configurazione Logback temporanea. [Comandi](../../../tools/java-oracles/p2p-membership/README.md#mutual-admission-and-graceful-departure-at-a-java-seed) |
| Pool TLS | 1 harness passato con 5 scenari, inclusi fiducia della CA e annullamento della handshake. [Comandi](../http-pool-tls-progress.md#probe-contract) |
| Carico compilato con l’SDK originale | 2 passati con Docker simulato e workload compilato dalla revisione fissata. [Comandi](container-runtime-lifecycle.md) |
| Docker simulato con rete nominata | 5 passati in un namespace locale privato. Il checksum di `/etc/hosts` dell’host coincide prima e dopo. [Comandi](../../superpowers/plans/2026-12-04-local-container-providers.md#local-named-network-process-fixture) |
| Docker nativo | 3 passati. L’inventario condiviso tra Engine e CLI passa. `native_engine_name_conflict_preserves_the_original_running_container` e `native_engine_publishes_six_concurrent_starts_on_distinct_host_ports` passano su Docker Engine 28.5.2 rootless con RootlessKit e VPNKit. Un primo tentativo in un namespace manuale si era fermato su `permission denied` durante il controllo di `docker-default` in AppArmor. [Prerequisiti](docker-adapters.md) |

DeepSeek via Claude Code `--effort xhigh` ha rivisto la distinzione tra
test locali, prerequisiti nativi e scostamenti di compatibilità.
Separatamente, la suite containerd verifica che le nuove registrazioni
con riferimenti a `imagePullSecrets` ricevano 400 prima di contattare il
daemon. La prova verifica anche il recupero del campo nei cataloghi
esistenti.
[Scheda containerd](containerd-recovery.md)

## Varianti parametrizzate JUnit

Sulla revisione Java fissata e con JDK 25, tutti i 95 metodi
`@ParameterizedTest` dei 16 moduli hanno eseguito almeno una variante.
Passano 278 invocazioni senza fallimenti né skip, incluse quattro
invocazioni TestKit del progetto di build. Le due factory di saturazione
SDK sono state verificate separatamente, con 12 invocazioni ciascuna.

Il runner forza l’esecuzione dei metodi selezionati e registra progetto,
classe e nome JVM tramite il listener Gradle. Se Gradle termina senza
eseguire alcun metodo, il runner fallisce. La fixture di controllo ha
riprodotto questo caso simulando l’uscita 0 di Gradle senza eventi JUnit.
Il riepilogo riporta anche metodi mancanti, invocazioni inattese ed esiti
saltati o falliti. DeepSeek via Claude Code `--effort xhigh` ha rivisto
la selezione e la distinzione tra un esito e la sola presenza del metodo.

Eseguire con JDK 25 e una copia temporanea Java della revisione fissata.
I due comandi Gradle iniziali usano `--offline`. La prova TestKit esegue
al proprio interno il dry run previsto dal riferimento Java.

```sh
python3 tools/java-oracles/verify_parameterized_tests.py "$JAVA_REFERENCE" "$AUDIT_OUTPUT"
```

Il riepilogo è `summary.json` con SHA-256
`5da0afada5bdef20a159bed0e5841fa0ef24cd0f58149650f889f7e22a47b614`
per questa esecuzione. Le varianti misurano il riferimento Java.
Le schede riportano le prove di equivalenza Rust e i casi ancora aperti.

## Pubblicazioni del catalogo a 1, 100 e 1.000 voci

- L’oracolo JUnit e la nuova prova Rust passano tutte le dodici combinazioni
  di dimensione e mutazione. Ogni mutazione Rust sostituisce una sola volta
  il file del catalogo e lascia il contenuto atteso su disco. Lo scale invia
  inoltre una sola richiesta di modifica al provider simulato.
- Passano 38 prove Rust del lifecycle gestito e 10 regole sorgente.
  DeepSeek via Claude Code `--effort xhigh` ha rivisto il confine tra il
  ripristino iniziale, la misura e la richiesta di scala. Le misure di
  tempo e dimensione sono baseline locali. [Dati e comandi](catalog-lifecycle.md#misura-locale-delle-pubblicazioni)
