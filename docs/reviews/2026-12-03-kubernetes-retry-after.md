# D24 proposta — rispettare Retry-After nella gestione Kubernetes

**Stato: approvata dall’utente il 2026-12-03, implementata e verificata nel client privato cfg(test), integrazione pubblica ancora aperta.** La differenza riguarda i tentativi verso l'API Kubernetes, non le invocazioni delle funzioni o gli SDK.

Il [probe Java originale](../../tools/java-oracles/k8s-retry-after/README.md) riproduce un difetto nella dipendenza Fabric88.0.0: dopo HTTP429 con `Retry-After: 5`, tre esecuzioni hanno ripetuto lo stesso POST dopo154,105 e104ms invece di attendere5s. La configurazione è quella originale NanoFaaS, con backoff100ms. Nessuna risorsa o credenziale reale.

Nel sorgente Fabric8, StandardHttpClient calcola il massimo fra backoff e Retry-After; AsyncUtils controlla il risultato ma programma il tentativo usando il vecchio intervallo. Il problema è nel codice della dipendenza usata da NanoFaaS, non in una nuova policy Rust.

## Proposta

Nel port Rust usare effettivamente il ritardo calcolato: `max(backoff, Retry-After valido)`, mantenendo limiti dei tentativi, cancellazione e altri contratti di gestione da verificare. Nessuna nuova coda o storico; solo un diverso istante del timer già necessario. Header assente/non valido conserva il backoff. Per esempio429 + Retry-After5 rinvia il nuovo tentativo almeno5s; le operazioni sotto throttling possono richiedere più tempo, evitando di riprovare prematuramente.

L’utente ha approvato lo scostamento nei tempi rispetto al difetto Java. Il bug è segnalato nell’[issue Java #299](https://github.com/Nanofaas/nanofaas/issues/299). Il task corrente del client condiviso401 è indipendente e prosegue; non implementa ancora questa decisione. Il retry HTTP-date e l'interazione con deadline/cancellazione saranno verificati nel task della politica di gestione, senza assumere che questo probe li dimostri.

Implementazione accettata con878 test core passati/1 ignorato e26 test mirati, inclusa attesa reale su HTTP e cancellazione oltre il timer. [Revisione e limiti](2026-12-03-kubernetes-management-retry-implementation.md). Questa accettazione non completa bootstrap, consumo del corpo della risposta o semantica dei timeout.
