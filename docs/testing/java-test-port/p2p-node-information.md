# P2P discovery, informazioni dei nodi

Il collector legge catalogo, metriche e inventario dal rispettivo owner.
Il cache locale possiede stato, età e maschera delle categorie. Il codec
applica vincoli a forma e dimensioni. Il servizio remoto possiede i
ticket delle richieste e verifica la membership prima della pubblicazione.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `NodeInformationCodecTest.boundsCategoryBytesAndRejectsDeepAdditiveFields` | Categorie grandi degradano localmente, JSON troppo profondo e risorse non finite sono respinti | Equivalente per composizione · `encode_replaces_oversized_functions_exactly_like_java`, `unknown_fields_are_ignored_within_the_read_constraints` e `decode_rejects_typed_constraint_violations` separano i tre confini. |
| `NodeInformationCodecTest.emptyAvailableIsDifferentFromDisabled` | Una categoria vuota e disponibile conserva un array, una disabilitata conserva un null | Equivalente · `fixture_preserves_null_and_availability_semantics` confronta lo stato e i dati con la fixture Java. |
| `NodeInformationCodecTest.rejectsIdentityMismatchVersionsAndOversizedPayloads` | Il decoder applica il limite di un MiB, verifica identità e revisione | Equivalente · `decode_rejects_wrong_identity_and_trailing_tokens`, `decode_rejects_wrong_schema_and_blank_identity` e `decode_rejects_payload_over_one_mib`. |
| `NodeInformationCodecTest.oversizedCategoryDoesNotEraseOtherCategories` | Il superamento del limite modifica solo la categoria coinvolta | Equivalente · `encode_replaces_oversized_functions_exactly_like_java` confronta la proiezione completa con l’oracolo e `encode_replaces_only_the_invalid_category` verifica esplicitamente le categorie residue. |
| `NodeInformationCodecTest.rejectsMissingStructureAndAcceptsAdditiveFields` | I record richiesti sono obbligatori e i campi additivi entro i vincoli sono compatibili | Equivalente per composizione · `decode_rejects_category_metadata_violations` e `unknown_fields_are_ignored_within_the_read_constraints`. |
| `NodeInformationCollectorTest.catalogChangesAndWorkloadUseRealSourcesWithoutExposingEnvironmentOrEndpoints` | Condivisione di funzioni e carico dai rispettivi owner senza dettagli estranei | Portato · `node_information_samples_only_shared_catalog_and_workload_fields` esclude endpoint e ambiente, rileva due lease reali, il limite effettivo e, con coda compilata, due prenotazioni con backlog dispatchable. Dopo la deregistrazione sparisce la sola funzione rimossa, sia dal catalogo sia dal carico esposto, mentre le sue lease restano in vita. |
| `NodeInformationCollectorTest.missingSourcesAreNotEmptySuccesses` | Fonti mancanti producono stato indisponibile o parziale, non un successo vuoto | Portato · `collector_preserves_observed_zero_and_reports_unavailable_sources` verifica NO_PROVIDER, un guasto reale del catalogo che produce NO_CATALOG, una risposta risorse parziale con la sola memoria osservata e NO_MEASUREMENTS quando anche la memoria viene meno. |
| `NodeInformationCollectorTest.actualZerosArePreservedAndUnsupportedGaugesRemainNull` | Uno zero osservato è distinto da un valore non supportato | Portato con una fonte CPU Linux a quota esplicita · `collector_preserves_observed_zero_and_reports_unavailable_sources` legge `memory.current` e due campioni CPU da file cgroup v2 controllati. Il JSON conserva entrambi gli zeri, i campi CPU di processo e heap JVM restano null e il catalogo sano e vuoto resta AVAILABLE. Il primo campione e la prima lettura dopo la riattivazione espongono CPU null. |
| `NodeInformationExchangeTest.changingOneFlagPreservesOtherCategoriesAndTheirCollectors` | Modificare una condivisione non cancella le altre categorie e non riavvia le loro raccolte | Portato · `enabling_images_preserves_function_and_resource_samples_and_cadence` abilita le immagini a metà intervallo. Il nuovo campione immagini appare mentre funzioni e risorse conservano i campioni originali. Una riapplicazione degli stessi flag conserva la vista e i due collector aggiornano alla cadenza precedente. |
| `NodeInformationExchangeTest.localInspectionAppliesTheSameCategoryLimitsAsTheWire` | La vista locale applica gli stessi limiti del payload remoto | Portato · `local_inspection_applies_the_same_category_limit_as_peer_replies` fornisce al ciclo di raccolta una categoria funzioni sovradimensionata. La route HTTP locale restituisce 200, LIMIT_EXCEEDED e dati null per le funzioni. Immagini e risorse conservano i dati e tutte le categorie coincidono con la codifica usata per rispondere ai peer. |
| `NodeInformationExchangeTest.pollingRoundKeepsItsTransportWhenActivationReplacesIt` | Una richiesta precedente non migra sul trasporto di una nuova attivazione | Specifico dell’API Java per la sostituzione del trasporto sullo stesso exchange. Il poller Rust acquisisce un client per tutta la sua vita. `information_round_discards_a_reply_from_a_retired_activation` verifica il completamento del round in corso durante una riattivazione e pubblica il nuovo campione solo nel round seguente. |
| `NodeInformationExchangeTest.limitsPeerConcurrencyAndDoesNotOverlapPollingRounds` | La fan-out ha un limite e un round lento non moltiplica le richieste | Portato · `information_poll_drains_a_bounded_round_across_a_second_tick` trattiene quattro richieste alla volta nella coda applicativa reale. Dodici peer ricevono una richiesta ciascuno, anche se il primo giro supera il successivo tick. Un nuovo giro parte al tick seguente. |
| `NodeInformationExchangeTest.advertisedAgeExpiresEvenWhenReceiptIsFresh` | La ricezione non azzera l’età dichiarata della singola categoria | Equivalente · `observations_age_and_bad_or_replaced_peer_results_do_not_overwrite_them` conserva età e timestamp e osserva una categoria STALE prima della scadenza del record. |
| `NodeInformationExchangeTest.disabledImagesNeverCallBackendAndTimedOutCallsCannotOverlapOrPublishLate` | La categoria disattivata non chiama il provider, una raccolta pendente non si sovrappone e il suo risultato scaduto è scartato | Portato al confine del collector · `timed_out_image_collection_cannot_publish_after_sharing_changes` prova una categoria disabilitata, una richiesta Kubernetes sospesa fino al TIMEOUT e una risposta di un campione superato consegnata prima del suo timeout. Il collector attende la richiesta in volo prima di avviare la successiva e pubblica soltanto l’inventario fresco. La cancellazione del timeout agisce lato client. |
| `NodeInformationExchangeTest.receivesWithSharingOffAndRejectsLateResponseAfterPeerReactivation` | La ricezione funziona senza condivisione locale, ma le risposte da un’attivazione precedente sono scartate | Portato per composizione · `information_round_discards_a_reply_from_a_retired_activation` esclude e riattiva il peer via API mentre la risposta è in volo. Il quinto peer del round entra dopo il completamento della vecchia richiesta e la vista del peer riattivato resta NOT_RECEIVED fino alla risposta del nuovo round. `a_peer_receives_catalog_information_with_all_local_sharing_disabled` verifica lo scambio di un catalogo reale tra due binari su loopback con tutte le categorie locali del ricevitore disabilitate. |
| `NodeInformationExchangeTest.receiptCannotExtendSourceAgeAndIsolationClearsCache` | L’età della fonte sopravvive alla ricezione e l’isolamento rende indisponibile la vista remota | Equivalente per composizione · la prova del cache remoto verifica età e scadenza monotona. `participation_state_route_orders_projections_departure_and_rejoin` osserva la vista remota inattiva durante l’isolamento. |
| `NodeInformationExchangeTest.everySharingCombinationMasksImmediately` | Tutte le combinazioni dei flag mascherano subito le rispettive categorie | Portato · `the_same_local_reader_applies_all_eight_sharing_masks_immediately` applica le otto combinazioni allo stesso owner e decodifica dallo stesso reader subito dopo ogni aggiornamento. Ogni categoria disabilitata è DISABLED e priva di dati. |
| `NodeInformationThreeNodeTest.exchangesRealImagesWithReceiveOnlyNodeAndMasksAtRuntime` | Tre nodi scambiano inventario, catalogo e risorse, anche con ricevitore passivo e aggiornamenti live | Portato al binario · `three_nodes_exchange_provider_images_and_apply_live_masks` usa due fixture Kubernetes con inventari distinti, registrazioni reali e un nodo con condivisione locale disabilitata. Verifica una richiesta attiva e una in coda, rimozione dal catalogo e dal carico, mascheramento delle immagini, esclusione, isolamento e ricezione di dati nuovi al rientro. Il valore esatto della memoria è verificato separatamente nella fixture cgroup controllata. |
| `P2pInformationHttpTest.bothRoutesUseExistingGate` | I due endpoint informativi condividono il gate amministrativo | Portato al binario · le prove di startup verificano 404 su entrambe le route con ciascuno dei due switch spento. |
| `P2pInformationHttpTest.typedInformationAndRuntimeConfigAreExposedOverHttp` | HTTP restituisce le informazioni tipizzate, respinge peer ignoti e accetta variazioni validate della condivisione | Equivalente al binario · `admin_config_reports_effective_policy_and_explicit_null_overrides`, `admin_config_patch_updates_projections_and_survives_restart` e `participation_state_route_orders_projections_departure_and_rejoin` verificano i tre confini e ora includono il peer sconosciuto a gate aperto. |
| `P2pInformationRuntimeHintsTest.metadataIncludesAllWireAndHttpInformationRecords` | L’AOT Java registra i tipi riflessivi necessari al codec e all’API | Specifico Java · Rust verifica gli stessi record pubblici tramite fixture wire, test HTTP e OpenAPI. |

## Fonte della misura CPU

Su Linux, con risorse P2P abilitate, il collector legge `cpu.max` e
`cpu.stat` dal cgroup v2 corrente. Per una quota finita il denominatore
usa quota e differenza di `nr_periods`, come nel ramo a quota esplicita
OpenJDK 25. `constrained_cpu_preserves_zero_and_rejects_an_invalid_interval`
copre uno zero, un valore positivo, contatori a ritroso, modifica della
quota, dati incompleti e quota illimitata. Il ciclo delle risorse conserva
un solo campione per epoca di partecipazione e condivisione. Una lettura
mancante interrompe il confronto. Usa lo stesso task e la stessa operazione
bloccante della raccolta memoria.

La revisione DeepSeek ha individuato due regressioni. Due letture con lo
stesso numero di periodi conservano la base se il contatore d’uso è
cresciuto. Nella fixture il campione completo restituisce così 0,5 invece
di 0,3. L’identità del file aperto, dispositivo e inode, impedisce di
confrontare campioni di un cgroup ricreato allo stesso percorso anche con
contatori apparentemente crescenti. La sostituzione del file nella
fixture riproduce questo caso. Il binario finale è stato verificato anche
su loopback con una quota reale al 50%.

La variante Rust lascia `environmentCpuRatio` a null fuori dai cgroup v2
con quota finita. Java può pubblicare anche l’utilizzo della CPU host o dei
core selezionati tramite cpuset. Il campo è esposto dall’API informativa.
Nella revisione Java di riferimento nessun algoritmo di routing o offload
lo usa per prendere decisioni. I dettagli dei contatori sono documentati
nelle [interfacce cgroup v2 del kernel](https://docs.kernel.org/admin-guide/cgroup-v2.html).
