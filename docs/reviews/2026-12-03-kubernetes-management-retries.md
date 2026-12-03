# Retry delle richieste di gestione Kubernetes

Il [probe Java originale](../../tools/java-oracles/k8s-management-retry/README.md) verifica tre casi: CREATE Deployment riceve500,429 oppure la connessione viene chiusa dopo aver letto l'intera richiesta. La richiesta successiva riesce. Il client creato dal metodo originale KubernetesClientConfig invia due POST identici in tutti e tre i casi.

La configurazione originale restituisce backoffLimit10 e intervallo iniziale100ms. Il probe legge questi default ma non esaurisce tutti i tentativi. La riesecuzione pulita da una classe Java originale e senza sostituti ha prodotto SHA256 `22b0c75720f0090855ceb3ae9f9568552b1f62a83b513a7dcb9e873b2bbfc5af`.

## Conseguenza per il port

I precedenti probe delle risorse disabilitavano i retry per isolare metodi, corpi ed errori. Non dimostrano che Java in produzione eviti i retry dei POST di gestione. Questa politica è distinta dal dispatch delle invocazioni NanoFaaS: non va trasferito qui il divieto di ripetere ciecamente il POST di una funzione.

Il client condiviso del task corrente deve preservare la configurazione esplicita ricevuta e aggiungere soltanto il refresh401. Prima di esporre il provider conserveremo il contratto di gestione Java tramite una politica esplicita, senza assumere equivalenza con i default kube.

Dal sorgente kube5.2.0, la sua `server_retry` predefinita usa15 retry, partenza5ms, massimo1000s e status429/503/504; non tratta genericamente500 o gli errori di trasporto. Dal sorgente Fabric8 il backoff cresce con esponente massimo5, i retry riguardano429/5xx e IOException (esclusi errori TLS di fiducia terminali). Questi sono riscontri di sorgente, non prove complete di tempi/esaurimento. Restano da verificare deadline totale, Retry-After, classificazione TLS e interazione con401/watch.

La prova usa solo loopback e credenziali sintetiche. Non stabilisce se il primo tentativo sia stato applicato da un apiserver reale, né attribuisce ogni retry del caso di connessione chiusa a JDK o Fabric8. Nessun SDK o codice Java di produzione modificato.
