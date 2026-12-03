# Aggiornamento ambiente Kubernetes — revisione e verifica

Il manager privato aggiorna l'ambiente del primo container tramite JSON Patch. Riusa il builder esistente, evita scritture quando il Deployment manca o l'ambiente è già uguale, altrimenti legge di nuovo e conserva la resourceVersion della lettura fresca. Repliche, immagini, sidecar e annotazioni non vengono sovrascritti.

La patch sostituisce soltanto il campo env quando necessario, senza un motore generico di differenze o una nuova dipendenza. Se alla seconda lettura env è già uguale, invia la sola resourceVersion come Java. Risorse malformate o scomparse alla seconda lettura producono errore; le fixture disabilitano i retry del client per isolare il contratto.

## Revisione indipendente

Codex ha individuato che la prima implementazione leggeva la risposta PATCH come testo, accettando anche HTTP200 con `[]`. Il [probe Java originale](../../tools/java-oracles/k8s-environment-response/README.md), rieseguito da estrazione e compilazione pulite, mostra invece KubernetesClientException. Il test Rust ha riprodotto il falso successo; la correzione usa `Client::request::<Deployment>` e il caso ora passa.

840 test core passati, zero falliti, uno ignorato; formatter e clippy all-targets riusciti. Tredici test dell'ambiente verificano sequenze GET/GET/PATCH, content type, resourceVersion, no-op, errori, scomparsa e risorse malformate. Le operazioni emesse vengono applicate allo stato della seconda lettura per verificare la conservazione dei campi estranei. Restano passanti31 test delle altre operazioni,10 di cancellazione e9 dei builder.

Hash sorgente stabili, manifest/lock e grafo normale invariati. SDK:262 file verificati, zero modificati o mancanti. [Comandi e hash](../testing/m4-kubernetes-environment-update.json).

Il codice rimane cfg(test), senza provider pubblico. Autenticazione condivisa, watcher, pool, catalogo/API e rollout restano aperti. Le fixture non attestano il controllo resourceVersion di un apiserver reale. Nessuna nuova misura di footprint. I retry di gestione Fabric8 vanno mappati separatamente dal refresh401 prima dell'integrazione pubblica: il comportamento con retry disabilitato dei probe non è una prova dei default Java.
