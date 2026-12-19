# CLI Rust e ricette

Riferimento Java [848c8421](https://github.com/Nanofaas/nanofaas-control-plane-java/commit/848c842156e41e2ac1263815e39059600245a526) per la sola estensione CLI.

1. Conservare il comportamento storico della build senza ricetta. Verificare che la ricetta core rifiuti offline le estensioni assenti.
2. Usare la selezione validata da xtask per la CLI indipendente e per l’assembly esplicito. Cargo esclude il runtime server dal client. Il driver possiede lock, staging e provenienza degli artefatti.
3. Estendere il parser e il trasporto HTTP della CLI. Le estensioni preparano una richiesta alla volta senza retry o stato condiviso. Il server conserva la gestione di sessioni e code.
4. Verificare i tre eseguibili con la matrice Java di 36 operazioni e con test mirati su errori, digest e metadati. Verificare separatamente il contratto pubblicato e il server reale.
5. Eseguire i controlli locali su un checkout pulito, confrontare gli artefatti e documentare le differenze. Un solo push finale e una PR.
