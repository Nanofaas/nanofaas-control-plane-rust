# Refresh delle credenziali Kubernetes — evidenza Java

Otto scenari del [probe riproducibile](../../tools/java-oracles/k8s-auth-refresh/README.md) verificano il client Fabric8/JdkHTTP originale contro HTTP locale. Sei invocano il metodo originale KubernetesClientConfig della baseline8a681ff4; due isolano Basic auth e token esplicito tramite Config Fabric8. La riesecuzione da sorgente estratto e compilato in una directory nuova ha prodotto lo stesso risultato: SHA256 `75fcf1fcb51d0d17ba5f9a2005878c9f35320f480e0cd39cb5ef5a8ad54a24d3`.

Il token del service account e quello inline nel kubeconfig sono ricaricati dopo401, con un solo tentativo aggiuntivo. Un secondo401 viene propagato. Nessun retry su403, Basic auth o token impostato esplicitamente. Durante il refresh, un endpoint cambiato nel kubeconfig non sostituisce quello del client esistente: viene aggiornato il token. Un kubeconfig esistente ma malformato fallisce prima di qualsiasi richiesta, anche se è disponibile un token service-account sintetico.

## Vincoli per il prossimo blocco Rust

- Condividere il client tra manager e discovery e riusare i meccanismi kube/Tower disponibili; una sola autorità per la generazione delle credenziali.
- Un401 può richiedere refresh solo per una sorgente ricaricabile. Non confondere token inline caricato dal kubeconfig e token esplicito fisso.
- Conservare endpoint, namespace e identità TLS del client durante il refresh del token; non ripetere una selezione indiscriminata della connessione.
- Coalescere refresh concorrenti e ritentare la singola richiesta al massimo una volta dopo401. Non aggiungere nel livello401 retry per altri errori; preservare separatamente i [retry nativi delle richieste di gestione](2026-12-03-kubernetes-management-retries.md), che Java applica anche ai POST.
- Non usare senza adattamento `Config::infer()` per la selezione iniziale: nel sorgente kube5.2.0 ripiega sul service account per qualsiasi errore kubeconfig; il caso malformato Java sopra deve restare un errore.

Sono vincoli di progetto per preservare il riferimento, non un'implementazione o un nuovo scostamento approvato. Restano da verificare bootstrap completo e opzioni di configurazione, refresh concorrente/cancellazione, HTTPS, exec/OIDC, credenziali periodiche e watch. L'oracolo non dimostra questi aspetti né una rotazione della CA.

Il primo tentativo del harness mancava del parser YAML. È stato aggiunto Jackson YAML3.1.8, coerente con Jackson già usato nei probe, soltanto al harness Java. Hash/POM e dipendenze esatte sono nel bundle; non si dichiara una risoluzione Gradle completa. Nessuna dipendenza Rust o SDK modificata.
