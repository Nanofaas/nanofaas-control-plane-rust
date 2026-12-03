# Operazioni delle risorse Kubernetes — revisione e verifica

Il manager privato ora crea/ripristina le risorse, scala i Deployment e legge le repliche. DeepSeek ha implementato il blocco; Codex ha revisionato codice e richieste HTTP ed eseguito una verifica indipendente dopo le correzioni.

La creazione usa POST per risorse assenti e JSON Merge PATCH per quelle esistenti. Il rollback elimina soltanto oggetti la cui creazione è stata confermata nel tentativo corrente e conserva tutti gli errori di pulizia insieme alla causa iniziale. Il ripristino valida i nomi persistenti prima di qualsiasi richiesta e lascia intatte le risorse sane; non annulla i progressi parziali. Lo scaling segue GET scale → PUT senza resourceVersion → GET Deployment. Gli errori di osservazione vengono propagati, senza inventare disponibilità zero.

Un Service non headless viene eliminato e ricreato soltanto dopo una GET404: polling100ms entro30s, senza task o watcher aggiuntivi. Errori di API/trasporto e scadenza impediscono la POST.

## Correzioni della revisione

- La prima implementazione confondeva repliche assenti e zero nel ripristino. Il test indipendente ha fallito mostrando tre richieste invece delle sei attese. Il confronto ora conserva l'assenza, come Java `Objects.equals(null, 0)`: viene richiesto lo scaling a zero.
- Un Deployment esistente privo di spec produce un errore esplicito prima delle scritture.
- Eliminato lo stato `created_hpa` e il relativo ramo di rollback: dopo la creazione HPA non resta alcuna operazione fallibile.
- Aggiunte prove per errore API/trasporto durante l'attesa del Service e fallimento dell'ultima lettura dopo lo scaling.

## Verifica indipendente

827 test core passati, zero falliti, uno ignorato; formatter e clippy all-targets riusciti. Il blocco comprende31 test delle operazioni,10 regressioni della cancellazione e9 test dei builder. Tutte le interazioni usano un client kube concreto e HTTP TCP locale; le prove verificano sequenze, corpi, errori e conservazione delle risorse esistenti.

Hash sorgente stabili durante i controlli; nessun cambiamento a manifest/lock o grafo normale del core. SDK:262 file verificati, zero modificati o mancanti. [Comandi e hash](../testing/m4-kubernetes-resource-operations.json).

## Limiti

Il codice resta cfg(test): non abilita il provider pubblico, D23/409 o catalogo/discovery/pool/autenticazione condivisa. Le fixture non attestano admission, rollout, garbage collection o comportamento di un cluster reale. Una CREATE con timeout conserva l'incertezza già presente nel riferimento Java: non si dichiara assenza di risorse orfane.

Il builder HPA viene validato prima dell'I/O; il dominio è uno spec già risolto valido. La futura normalizzazione DEPLOYMENT deve ancora riempire i default, incluso maxReplicas10; questa scelta privata non introduce un rifiuto pubblico per default omessi. Non sono state eseguite nuove misure del binario o della RAM.
