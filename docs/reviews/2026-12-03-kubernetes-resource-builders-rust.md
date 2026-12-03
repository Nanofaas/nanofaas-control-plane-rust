# Builder Kubernetes Rust — incremento privato verificato

Ambito: costruzione privata di Deployment, Service e HPA, compilata solo nei test. Nessun provider esposto, nessuna dipendenza Kubernetes nel grafo normale previsto. Il confronto usa le 59 osservazioni originali Java al riferimento 8a681ff4, SHA JSONL 40825fb051fe7ffcb9f598c38ea0d3c55dada410285bb6d6fe9fd497fd287e19.

Revisione del codice: i confronti preservano l'ordine degli array; le variabili d'ambiente sono ricostruite da envEntries e le quantità CPU da stringhe decimali esatte. Le due eccezioni di precisione devono produrre errori tipizzati. I cinque casi headless usano il Service registrato dall'oracolo come input e il booleano Java come risultato atteso. I casi sconosciuti falliscono, senza skip generici.

Correzioni richieste a DeepSeek: parser HPA con cifre decimali BMP accettate da JDK25 (37 gruppi, 370 caratteri; esclusi i caratteri supplementari), controllo della dimensione CPU prima dell'espansione degli esponenti per input grezzi fuori dal dominio API. Correzioni applicate e verificate indipendentemente.

Limiti espliciti: una riga contiene un null in imagePullSecrets, non rappresentabile dal Vec<String> pubblico attuale. Il confronto elimina solo quel null, ne verifica la presenza e conta un gap; non è parità del binding pubblico. Il builder HPA richiede maxReplicas: Java normalizza la configurazione DEPLOYMENT prima del builder, passaggio ancora da integrare nel resolver Rust. I nomi mancanti non fanno parte del dominio validato. Prima di abilitare il provider occorre verificare resolver -> builder, binding imagePullSecrets, HTTP, watch, pool e lifecycle incluso D23. v1_33 indica la versione dei modelli, non una certificazione di cluster o scale-to-zero.

Verifica indipendente locale: 783 test passati, zero falliti e uno ignorato, inclusi nove test dei builder; fmt e clippy all-targets riusciti. Gli hash sorgente prima e dopo sono identici. Il grafo normale del core è identico alla baseline 4e67123: nessuna dipendenza Kubernetes aggiunta al binario core. SDK: 262 file verificati, zero modificati o mancanti. Il nuovo probe JDK è stato rieseguito dalla posizione pubblicata con risultato identico. Nessuna nuova misura di footprint in questo incremento.

[Evidenza riproducibile](../testing/m4-kubernetes-resource-builders.json), [probe JDK](../../tools/java-oracles/k8s-metric-target-digits/README.md), [piano](../superpowers/plans/2026-12-03-kubernetes-resource-builders.md). L'incremento è accettato come fondazione privata; M4 e D23 restano aperte.

Aggiornamento successivo: il gap `imagePullSecrets` è [chiuso e verificato](2026-12-03-null-image-pull-secrets.md); le prove di questo documento descrivono il precedente incremento 3493f3e.
