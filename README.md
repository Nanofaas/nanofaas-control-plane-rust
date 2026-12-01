# NanoFaaS Rust

Porting del control plane, dei 13 moduli e della CLI di NanoFaaS, progettato per ridurre dimensione degli artefatti e consumo di memoria su sistemi edge. Gli SDK multilinguaggio esistenti restano invariati.

**Stato: implementazione iniziale.** Toolchain locale verificata; inventario di 40 contratti accettato dopo revisione indipendente, con 33 test del validatore passati. Il primo server Rust gestisce il catalogo EXTERNAL in memoria e le probe, con 20 test di integrazione passati. Il dispatch è il prossimo incremento: non è ancora possibile invocare funzioni. Dimensioni e prestazioni non sono ancora misurate.

- [Design e decisioni architetturali](docs/superpowers/specs/2026-12-01-rust-port-design.md)
- [Milestone e criteri di accettazione](docs/ROADMAP.md)
- [Piano della prima milestone](docs/superpowers/plans/2026-12-01-local-feasibility.md)
- [Revisione del contributo DeepSeek](docs/reviews/2026-12-01-deepseek.md)

Il riferimento è [NanoFaaS Java](https://github.com/Nanofaas/nanofaas), inizialmente al commit `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Gli aggiornamenti upstream vengono valutati esplicitamente, senza spostare la baseline durante una verifica.

Codex mantiene architettura, piano e revisione. DeepSeek, tramite Claude Code con effort `xhigh`, contribuisce all'analisi e implementa incarichi circoscritti. Ogni consegna richiede verifica indipendente. Tutte le verifiche di esecuzione avvengono localmente, senza creare VM.
