# Rimozione HTTP Kubernetes — primitiva privata verificata

È implementato e verificato il primo componente di D23: la rimozione tenta sempre
HPA, Service e Deployment in quest'ordine. Ogni DELETE usa la propagazione
`Background`, come il default Fabric8 originale. Una risposta riuscita o 404 è
considerata pulita per questa operazione; gli altri errori vengono conservati tutti,
con tipo di risorsa, namespace, nome ed errore kube originale.

Un errore di trasporto o timeout significa pulizia non verificata: non dimostra
che la risorsa esista ancora. Il retry ripete le tre DELETE e considera già pulite
le risorse che rispondono 404. Non vengono aggiunte GET, tentativi di ripristino,
retry impliciti, attese della garbage collection o task per ogni risorsa.

Il manager usa un client concreto e un namespace fisso. La revisione Codex ha
sostituito l'esito con `Result<(), PartialDeprovision>`, eliminando `Default` e
`is_complete`: il risultato gode del normale controllo must_use di Rust. Ha anche
reso limitata nel tempo la chiusura della fixture, verificando l'esito del task e
annullandolo/attendendolo in caso di timeout.

## Verifica indipendente

- 796 test core passati, zero falliti, uno ignorato; formatter e clippy all-targets
  riusciti. Dieci test esercitano il componente con HTTP TCP locale reale.
- Successo completo; tutti 404; errore sulla prima, seconda o ultima risorsa;
  errori multipli e su tutte le risorse; connessione chiusa; timeout di lettura;
  retry dopo un esito parziale. Le prove controllano le richieste effettive,
  identità delle risorse e cause/status degli errori.
- Metodi, percorsi, Content-Type e corpo `{"propagationPolicy":"Background"}`
  sono verificati. Il timeout del client nella prova dedicata è 200 ms, con
  limite esterno di cinque secondi.
- Hash sorgente invariati durante le verifiche. Grafo normale del core invariato;
  kube 5.2.0 e 46 nuove versioni nel lock sono nel grafo di sviluppo, senza
  aggiornare versioni già presenti o aggiungere kube-runtime.
- SDK: 262 file verificati, zero modificati o mancanti.

[Comandi, scenari e hash](../testing/m4-kubernetes-removal-http.json).

## Ambito ancora aperto

Il componente è compilato solo nei test. Non espone un provider Kubernetes né
completa D23: restano stato pendente, 409 `FUNCTION_REMOVAL_PENDING`, blocco delle
invocazioni/modifiche, retirement della generazione, proprietà del lavoro dopo la
disconnessione del chiamante, effetti sul catalogo e riconciliazione al riavvio.
Il client condiviso e il refresh delle credenziali restano da integrare.

Le prove usano un'API simulata locale, non un cluster reale. Non attestano garbage
collection, HPA o footprint del provider finale. Il [probe separato del catalogo
Java](../../tools/java-oracles/registry-pending-removal/README.md) verifica soltanto
record persistente e marcatore volatile, non il ripristino completo del provider.
