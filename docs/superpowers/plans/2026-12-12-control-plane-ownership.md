# Organizzazione del control plane Rust

Baseline 47a578d. Il cambiamento riguarda soltanto le responsabilità fisiche e i controlli statici. La CLI resta indipendente. Nessun nuovo crate o cambiamento del protocollo.

1. Acquisire il grafo degli import, la mappa di compilazione e i risultati del controllo architetturale prima degli spostamenti.
2. Scrivere prove negative per file senza proprietario, accessi ai dettagli di implementazione, dipendenze inverse dagli strumenti condivisi e percorsi HTTP annidati. Verificarne il fallimento.
3. Registrare bootstrap, domini core, shared e componenti opzionali nel controllo. Conservare le regole sui provider, sulle API e sui moduli numerici.
4. Spostare i 37 moduli lasciando lib.rs e main.rs alla radice. Mantenere nomi logici, visibilità, attributi cfg, ordine di pubblicazione, lock, ammissione e shutdown. Correggere percorsi relativi, riferimenti operativi e documentazione.
5. Confrontare riferimenti e sorgenti con la baseline, verificare composizioni e compilazione dei test, eseguire controlli Cargo e architetturali. Distinguere le prove di esecuzione dalle verifiche statiche. Un solo push e una PR alla fine.
