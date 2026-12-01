# NanoFaaS Rust

Porting del control plane, dei 13 moduli e della CLI di NanoFaaS, progettato per ridurre dimensione degli artefatti e consumo di memoria su sistemi edge. Gli SDK multilinguaggio esistenti restano invariati.

**Stato: implementazione iniziale.** Toolchain locale verificata; inventario di 40 contratti accettato dopo revisione indipendente, con 33 test del validatore passati. Il server Rust gestisce un registro EXTERNAL volatile, invocazioni HTTP e probe: 65 test passati, incluso il runner dei 40 contratti. Lifecycle, saturazione e retention sono verificati; composizione verificata; le misure di memoria restano da completare per chiudere la prima milestone. La CLI minima è verificata con 56 test, comprese due prove contro il server reale. Il core release verificato occupa 6,97 MiB; una [prova preliminare](docs/testing/footprint-preflight.md) ha osservato 6,70 MiB di RSS di picco, mentre il benchmark prolungato resta da completare.

- [Design e decisioni architetturali](docs/superpowers/specs/2026-12-01-rust-port-design.md)
- [Milestone e criteri di accettazione](docs/ROADMAP.md)
- [Piano della prima milestone](docs/superpowers/plans/2026-12-01-local-feasibility.md)
- [Revisione del contributo DeepSeek](docs/reviews/2026-12-01-deepseek.md)

Il riferimento è [NanoFaaS Java](https://github.com/Nanofaas/nanofaas), inizialmente al commit `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Gli aggiornamenti upstream vengono valutati esplicitamente, senza spostare la baseline durante una verifica.

Codex mantiene architettura, piano e revisione. DeepSeek, tramite Claude Code con effort `xhigh`, contribuisce all'analisi e implementa incarichi circoscritti. Ogni consegna richiede verifica indipendente. Tutte le verifiche di esecuzione avvengono localmente, senza creare VM.

## Avvio della slice attuale

Richiede la toolchain indicata in `rust-toolchain.toml` e un linker C disponibile.
Sulla macchina di sviluppo, la toolchain locale si attiva con
`source .local/toolchain-env.sh` (file locale non versionato).

```bash
cargo run -p nanofaas-control-plane --locked -- --experimental-in-memory
```

API su `127.0.0.1:8080`, probe su
`http://127.0.0.1:8081/actuator/health`. Il flag conferma che il catalogo è
volatile: le funzioni registrate si perdono al riavvio. La slice attuale gestisce
registrazione/lista/lettura/cancellazione, invocazioni EXTERNAL senza retry e stato
delle esecuzioni. Richiede `maxRetries: 0`; le capacità M2 sono rifiutate esplicitamente.
Vedere [funzionalità e limiti verificati](docs/testing/server-progress.md).

La CLI minima si esegue con `cargo run -p nanofaas-cli --locked -- --help`.
Include gestione delle funzioni, invocazione e lettura dello stato; vedere
[comandi, limiti e prove locali](docs/testing/cli-progress.md).

## Build con manifest

Cargo compila il Rust; `xtask` valida la selezione esatta dei moduli e produce
binario e manifest. Richiede sorgenti salvati in un commit, checkout pulito e
una directory di destinazione nuova o vuota.

```bash
cargo run -p xtask --locked -- modules validate --preset core
cargo run -p xtask --locked -- build --preset core --profile release --output artifacts/core
```

Il core non include moduli opzionali. Per includere il solo modulo già portato,
sostituire `--preset core` con `--modules build-metadata` e scegliere un'altra
directory di output. Gli altri dodici moduli sono ancora da implementare:
la validità della loro selezione non implica che siano costruibili.
Vedere [composizione e prove degli artefatti](docs/testing/composition-progress.md).

Gradle resta negli SDK e negli altri componenti Java originali. Le prove con
[SDK Rust e Python invariati](docs/testing/sdk-compatibility-progress.md)
verificano la comunicazione HTTP senza richiedere modifiche agli SDK.
