# D23 approvata — cancellazione Kubernetes parziale

Stato: **approvata dall'utente il 2026-12-03**: «Sì, correggi la cancellazione
parziale». La correzione è un requisito dell'implementazione M4; non è
ancora implementata nel provider Rust.

Difetto Java riprodotto e segnalato in
[issue #298](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/298).
Riferimento: `8a681ff4a83badd28f8350f68f227737e8cb5ce8`.

## Evidenza

Il ResourceManager originale, con Fabric8 8.0.0 e trasporto JDK contro una
API HTTP locale, esegue:

1. DELETE HPA: riuscito; la risorsa viene rimossa dalla fixture.
2. DELETE Service: HTTP 500; la risorsa resta nella fixture.
3. DELETE Deployment: non tentato.

L'eccezione è `KubernetesClientException`, non
`PartialDeprovisionException`. Dal percorso sorgente di `FunctionService`
risulta che il flag `deprovisioned` rimane falso: il chiamante ripristina la
registrazione senza riconciliare il backend. L'HPA eliminato non viene
quindi ricreato da quel rollback.

La [riproduzione](../../tools/java-oracles/k8s-partial-deprovision/README.md)
compila 19 classi originali e usa un solo sostituto di compilazione,
limitato alla costante del nome backend. È stata eseguita due volte,
inclusa una nuova estrazione e compilazione. Hash del risultato:
`adc70944d0033a6a854aece93d25dafb19466931e69988c59c5e9cbeb064a3a7`.
FunctionService e il cluster reale non sono stati eseguiti: la conseguenza
del rollback è verificata nel sorgente, non con una prova end-to-end.

## Decisione per Rust

Rispettare il contratto SPI già previsto da Java: tentare tutte le rimozioni
possedute, raccogliere errori e risorse rimaste, mantenere la responsabilità
della pulizia e segnalare l'esito parziale. Il lifecycle usa il percorso
esistente di rimozione pendente: HTTP 409 `FUNCTION_REMOVAL_PENDING`,
invocazioni e modifiche bloccate, nuovo DELETE per riprendere la pulizia.
Non si presenta la funzione come ripristinata quando mancano risorse.

È una differenza osservabile rispetto al provider Kubernetes difettoso;
non modifica SDK, limiti di concorrenza o i percorsi di cancellazione riusciti.
Non introduce uno schema di persistenza nuovo. Il comportamento di recupero
al riavvio deve essere verificato separatamente contro il lifecycle Java.

L'utente ha scelto la correzione rispetto alla riproduzione dell'errore Java
e del rollback senza riconciliazione. La produzione del provider resta
aperta; gli oracoli dei builder proseguono in parallelo alla preparazione
del lifecycle.

## Verifiche richieste per l'accettazione M4

Queste prove sono pianificate, non ancora eseguite sul provider Rust:

- HPA rimosso, Service in errore, Deployment rimovibile: verificare che anche
  il DELETE del Deployment sia tentato e che il risultato sia 409
  `FUNCTION_REMOVAL_PENDING`.
- Ripetere con errore sulla prima e sull'ultima risorsa, e con più errori:
  nessun errore deve saltare le altre rimozioni; risorse assenti sono già pulite.
- Durante la rimozione pendente, invocazione, PATCH e registrazione dello
  stesso nome non devono rendere nuovamente utilizzabile la funzione.
- Un nuovo DELETE, dopo il ripristino dell'API Kubernetes, deve completare
  la pulizia; verificare catalogo, pool e stato per generazione prima di
  consentire una nuova registrazione dello stesso nome.
- La disconnessione del chiamante durante DELETE non deve abbandonare il
  lavoro posseduto né lasciare la funzione disponibile dopo una pulizia parziale.
- Riavviare il processo dopo una pulizia parziale e verificare il recupero
  contro il contratto del catalogo Java. Non assumere che lo stato pendente
  sia già persistito: questa prova precede qualsiasi dichiarazione sul riavvio.

Le prove HTTP useranno un'API Kubernetes simulata locale con registro delle
richieste e stato delle risorse. Verificano il lifecycle e l'ownership del
port; non attestano comportamento di garbage collection o controller di un
cluster reale. Il percorso di rimozione pendente citato sopra è quello del
lifecycle Java da portare: il Rust attuale gestisce soltanto i record di
recupero `FUNCTION_APPLICATION_PENDING`, distinti da questo nuovo caso.

## Verifica separata del catalogo Java

È stato eseguito il [probe del caricamento in una nuova registry](../../tools/java-oracles/registry-pending-removal/README.md): 23 classi originali, catalogo su disco reale e un sostituto esplicito del solo Validator. Prima del caricamento `requireAvailable` rifiuta con FunctionRemovalPendingException; il salvataggio del record pendente non cambia i byte del catalogo. La nuova registry conserva il record di recupero con backend `k8s`, senza marcatore di indisponibilità, e mantiene la funzione gestita nascosta dalla vista pubblica.

Questo conferma separatamente record durevole e marcatore volatile. Non è una prova di riavvio completo, di FunctionCatalogRestorer o di riconciliazione del provider: quelle verifiche restano richieste per l'integrazione Rust. Riproduzione pubblicata rieseguita da una nuova estrazione/compilazione, SHA risultato `4ec1c4be552b494a3f1d98cb965a3608bf4c8c2276cc8370989974295a51990e`.

## Avanzamento Rust

La [primitiva HTTP privata](2026-12-03-kubernetes-removal-http.md) è implementata e verificata contro una fixture locale: tenta tutte le rimozioni, conserva gli errori e accetta 404 nei retry. L'integrazione D23 nel provider/API/catalogo non è ancora completata; nessuna delle prove di lifecycle sopra è sostituita da questo incremento.
