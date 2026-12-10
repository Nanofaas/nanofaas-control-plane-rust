# Piano di porting dei package del control plane in Rust

> **Per l’esecuzione** — usare `superpowers:subagent-driven-development` o `superpowers:executing-plans` per un incremento alla volta. DeepSeek via Claude Code sullo Spark con `--effort xhigh`, con revisione indipendente e collaudo locale di Codex.

**Obiettivo** — riprodurre i confini Java verificati e isolare il codec ScaleCube in una libreria Cargo privata.

**Architettura** — `nanofaas-control-plane` mantiene orchestrazione, stato e API esistenti. Input, catalogo e cache acquistano un confine interno verificabile. Il protocollo ScaleCube diventa una dipendenza Cargo opzionale e senza riferimenti al control plane.

**Tecnologie** — Rust 1.100.1, Cargo, Tokio per il framing già asincrono, Gradle/JDK 25 per le fixture Java, controlli architetturali del repository.

**Specifica e lavoro a monte** — nel checkout Java `nanofaas/docs/superpowers/specs/2026-12-09-control-plane-packages-design.md` e `nanofaas/docs/superpowers/plans/2026-12-09-control-plane-packages-java.md`. [Analisi Rust](../../architecture/library-extraction.md).

[Report di esecuzione e accettazione](../../testing/control-plane-packages.md).

## 0. Baseline e consegna Java

- [ ] Per ogni confine registrare lo SHA Java del refactoring, il test che prova il contratto e le fixture consegnate. Usare `728e5100` come riferimento di pianificazione e la revisione già fissata dalle fixture come controllo storico. Verificare che ogni nuova fixture distingua formato, semantica e sola collocazione del sorgente.
- [ ] Isolare il lavoro Rust e registrare la base effettiva. Ci sono modifiche locali a Holt, `concurrency-control → forecasting`, CI e documentazione. Prima dell’implementazione stabilire quale commit le porta e verificare che il refactoring non le sostituisca. Lasciare separato il piano più ampio delle SPI.
- [ ] Fare un passaggio sul diff Java `723b29fa..728e5100` per i percorsi toccati. Registrare come temi separati i cambi di comportamento su P2P, catalogo/provider, one-shot o altri sottosistemi. Portare qui solo il contratto specifico del corrispondente refactoring Java. Per un difetto emerso dopo la baseline registrare caso riprodotto e decisione separata.
- [ ] Eseguire `cargo test --locked --workspace --no-fail-fast` e `sh scripts/check_architecture.sh` sulla base Rust. Salvare la dimensione release e il picco RSS di core e P2P con la stessa ricetta e prova locale prima e dopo. Lasciare invariati SDK, API e OpenAPI, formato del catalogo, composizione pubblica e politica dei limiti.

## 1. Input di invocazione

**File** — `crates/control-plane/src/{lib,invocation,api}.rs`, nuovo `invocation_input.rs`, test `input_shape_review.rs` e `input_reference_capacity.rs`.

- [ ] Eseguire i due test Rust preesistenti e confrontare con i casi Java del piano a monte. Verificare gli estremi di profondità, larghezza, nodi e byte. Conservare il lessico grezzo, la precedenza dei rifiuti e la distinzione tra numero e oggetto con chiave sintetica di serde.
- [ ] Spostare `IngressInvocation`, `StringMaps`, `MapBindingError` e `validate_input(&RawValue, &Config) -> Result<usize, &'static str>` nel modulo `invocation_input`. Mantenere i percorsi usati oggi con una riesportazione da `invocation`. Forma e binding restano privati al componente; il modulo riceve i limiti e non possiede un permesso. Conservare le chiamate originali in `api.rs` e le fasi di ammissione.
- [ ] Estendere la regola per foglie numeriche/dati con un selettore specifico per `invocation_input`. Consentire `config` per i limiti e rifiutare dipendenze su `api`, `state`, `capacity`, scheduler e provider. Aggiungere una fixture che prova il rifiuto della dipendenza inversa.
- [ ] Eseguire `cargo test --locked -p nanofaas-control-plane --no-default-features --test input_shape_review --test input_reference_capacity --test input_references_review` e il checker sorgente. Chiudere con un commit dedicato.

## 2. Codec del catalogo

**File** — `crates/control-plane/src/{lib,catalog,catalog_coordinator,atomic_file}.rs`, nuovo `catalog_codec.rs`, test `catalog_restart.rs`, `catalog_generation.rs` e `catalog_patch_review.rs`.

- [ ] Eseguire le regressioni di catalogo e conservare i campioni schema 1 Java/Rust. Coprire ordine di schema sconosciuto, limite di record e rifiuto del documento, oltre a record con metadata omessi/null e campi di recupero. Far distinguere alle prove un errore precedente al rename da un commit incerto.
- [ ] Isolare `decode_snapshot(bytes: &[u8], limits: CatalogLimits) -> Result<Vec<CatalogEntry>, CatalogLoadError>` ed `encode_snapshot(entries: &[CatalogEntry], limits: CatalogLimits) -> Result<Vec<u8>, CatalogRejection>`. Il codec possiede visite JSON limitate, schema, ordinamento, validazione e default. `Catalog::load/save` conserva i tipi, l’I/O limitato e atomico e la precedenza degli errori. Il coordinatore continua a pubblicare solo dal risultato dell’operazione di persistenza e conserva le interazioni con i provider.
- [ ] Nel checker vietare al codec riferimenti a `atomic_file`, coordinatore, registry e provider. La dipendenza sui tipi dati del catalogo è esplicita. Eseguire almeno `cargo test --locked -p nanofaas-control-plane --no-default-features --test catalog_restart --test catalog_generation --test catalog_patch_review`, più i test del provider toccato se cambia un punto d’ingresso. Chiudere con un commit dedicato.

## 3. Package Cargo per il wire ScaleCube

**File** — nuovo `crates/scalecube-wire/` con un target libreria privato `nanofaas-scalecube-wire`; `Cargo.toml`, `crates/control-plane/{Cargo.toml,src/lib.rs}`, i file `p2p_frame`, `p2p_java_wire`, `p2p_membership_sync`, `p2p_membership_gossip`, `p2p_metadata_wire`, `p2p_failure_detector_wire`; `tools/architecture-dependencies.json`, `scripts/check_architecture_dependencies.py` e le [fixture P2P](../../testing/java-test-port/p2p-wire-transport.md).

- [ ] Fissare prima del trasferimento i byte delle fixture, la versione ScaleCube 2.7.12 e il comportamento su input troncato o fuori limite. La libreria possiede framing e codec tipizzati di sync, gossip, metadata e failure detector con le firme correnti di encode/decode. Definire il confine dell’envelope applicativo limitato a header e byte; l’adattatore `p2p_application_envelope.rs` conserva il significato di qualificatori e topic NanoFaaS. Mantenere privati i primitivi di serializzazione Java e una sola implementazione dei limiti.
- [ ] Aggiungere il package al workspace con `publish = false`; usare solo le dipendenze tecniche già necessarie, con Tokio I/O per il framing. Dalle feature attuali che compilano P2P, incluse le preview usate dalle prove, risolvere la libreria come dipendenza opzionale. Aggiornare anche il cablaggio `cfg(test)` affinché i test core esercitino gli stessi sorgenti senza un duplicato. Socket, task, scadenze, membership e consegna applicativa restano ai proprietari attuali.
- [ ] Aggiornare la policy Cargo, con fixture che rifiuta una dipendenza dalla libreria verso il control plane e un controllo che la libreria sia assente dal grafo core normale e di build. Le fixture wire devono poter essere usate da `cargo test -p nanofaas-scalecube-wire` conservando provenienza e senza richiedere il crate del control plane.
- [ ] Eseguire `cargo test --locked -p nanofaas-scalecube-wire` e `cargo test --locked -p nanofaas-control-plane --features p2p-discovery --test p2p_membership_process`. Eseguire le sezioni Java–Rust dei [probe membership](../../../tools/java-oracles/p2p-membership/README.md) per join bidirezionale, departure e request/reply usando la revisione originale e quella Java appena accettata. Eseguire la composizione Docker one-shot della CI e verificare sulle prove esistenti `send`, `broadcast`, correlazione e chiusura. Chiudere con un commit dedicato.

## 4. Cache dei corpi di risposta Rust e accettazione

**File** — `crates/control-plane/src/{lib,state,api}.rs`, nuovo `delivery_body_cache.rs`, test `delivery_sharing.rs` e `delivery_sharing_review.rs`.

- [ ] Raggruppare `DeliveryBodyKey`, `DeliveryViewKey`, `EncodedBody`, la mappa debole e `encoded_delivery_body` dietro una cache posseduta da `AppState`. L’API sceglie la vista e mantiene i codici di risposta. Conservare la serializzazione singola per chiave sotto lo stesso lock, il cap e la proprietà dei byte fino al termine della consegna. Lasciare i permessi ai proprietari esistenti.
- [ ] Eseguire `cargo test --locked -p nanofaas-control-plane --no-default-features --test delivery_sharing --test delivery_sharing_review --test status_delivery_review`. Verificare concorrenza, viste distinte e rilascio dopo l’ultimo clone. Chiudere con un commit dedicato.
- [ ] Rieseguire `cargo fmt --all -- --check`, `cargo test --locked --workspace --no-fail-fast` e `sh scripts/check_architecture.sh`. Eseguire la matrice provider della CI su Linux, controllare le fixture intenzionali e riportare perimetro di feature, codice di test e macro. Confrontare manifest/OpenAPI, grafo core, dimensione e RSS con la baseline. Documentare esiti e scostamenti prima di accettare il porting.
