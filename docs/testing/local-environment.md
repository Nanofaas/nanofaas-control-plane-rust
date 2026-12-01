# Ambiente locale per lo sviluppo

Rilevamento del 2026-12-01 nel PATH dell'ambiente di esecuzione Codex: Linux x86_64. È una fotografia dell'ambiente disponibile, non una verifica di tutto il software installato sulla macchina.

| Strumento | Esito ricerca nel PATH |
|---|---|
| Python 3, Git, GitHub CLI | disponibili |
| Rust cargo/rustc | non trovati |
| Compilatore C cc/clang | non trovato |
| Linker ld | disponibile |
| Java | non trovato |
| Docker, Podman, containerd/ctr, kubectl | non trovati |

## Toolchain predisposta

Il 2026-12-01 Codex ha installato strumenti locali sotto `../.toolchains/`, senza sudo e senza modificare profili shell o impostazioni globali:

- Rust `1.100.1 (20ddd0171 2026-11-25)`, Cargo `1.100.1`, rustfmt e clippy, tramite [rustup ufficiale](https://rust-lang.org/tools/install/).
- Zig `0.17.1`, come compilatore C/C++ e linker portabile, dal [download ufficiale](https://ziglang.org/download/); archivio verificato contro SHA-256 `3581863e3cbcfd0fce0efc682ce7e9e93da96668a977791d356a26d2a7e9b17a` pubblicato nell'indice ufficiale.
- Wrapper locali `cc`, `c++`, `ar`; target C `x86_64-linux-gnu.2.36`, coerente con la glibc dell'ambiente. Zig è uno strumento di build, non una dipendenza del prodotto.

La sessione usa `.local/toolchain-env.sh` (non versionato) per impostare Cargo/Rustup e le cache Zig sotto il workspace. Non assumere che queste directory esistano su altre macchine: l'ambiente standard può usare il proprio compilatore C e rustup.

Verifica eseguita: compilazione e linking di un piccolo programma Rust, seguito dall'esecuzione con successo (`Rust compiler and linker OK`). Questo prova la toolchain di base, non il prodotto, le dipendenze TLS o la compatibilità Java. Non sono ancora stati eseguiti test applicativi.

Le prime prove HTTP useranno processi locali. Test Java comparativi e integrazioni con container/Kubernetes rimarranno non eseguiti finché i runtime necessari non saranno disponibili localmente. Non creare VM per risolvere questa mancanza. La presenza di un client container non dimostra l'accessibilità del daemon.

Verifica usata: `shutil.which` per ciascun comando e `platform.system()/machine()` in Python. Le versioni dei tool e i dati hardware completi verranno registrati dal task 1 prima dei benchmark.
