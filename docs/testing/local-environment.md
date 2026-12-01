# Ambiente locale rilevato durante la pianificazione

Rilevamento del 2026-12-01 nel PATH dell'ambiente di esecuzione Codex: Linux x86_64. È una fotografia dell'ambiente disponibile, non una verifica di tutto il software installato sulla macchina.

| Strumento | Esito ricerca nel PATH |
|---|---|
| Python 3, Git, GitHub CLI | disponibili |
| Rust cargo/rustc | non trovati |
| Compilatore C cc/clang | non trovato |
| Linker ld | disponibile |
| Java | non trovato |
| Docker, Podman, containerd/ctr, kubectl | non trovati |

Non sono stati installati strumenti né eseguiti test applicativi. Prima di assegnare la prima implementazione occorre verificare nuovamente il PATH della sessione operativa e predisporre una toolchain Rust con linker funzionante. La presenza di un client container in un eventuale ambiente diverso non dimostra l'accessibilità del daemon.

Le prime prove HTTP possono usare esclusivamente processi locali. Test Java comparativi e integrazioni con container/Kubernetes rimarranno non eseguiti finché i runtime necessari non saranno disponibili localmente. Non creare VM per risolvere questa mancanza.

Verifica usata: `shutil.which` per ciascun comando e `platform.system()/machine()` in Python. Le versioni dei tool e i dati hardware completi verranno registrati dal task 1 prima dei benchmark.
