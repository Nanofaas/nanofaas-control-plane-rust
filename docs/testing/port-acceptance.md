# Accettazione locale del porting Rust

Riferimento Java `283e01a`. I binari e il pacchetto sono stati costruiti
dal sorgente `bcd0814`. Il workspace finale `c5e98bd` aggiunge il comando
`xtask modules list` con il suo test e documenta l’uso nel README.

## Distribuzione

Cargo e `xtask` gestiscono la composizione e il packaging Rust. Il plugin
Gradle continua a servire la build Java. Le sei ricette versionate e il
preset `java-default` compongono tutti i 13 moduli pubblici, confermati
dall’inventario `xtask` e dai manifest. Per ogni build sono stati verificati
profilo, moduli richiesti ed effettivi e digest del binario.

| Binario release Linux x86_64 | Byte | SHA-256 |
| --- | ---: | --- |
| core | 7.592.328 | `3a48cb2ee7b0060e8ed440770984239c10f68ee8c5d875e765c647e7f61899eb` |
| java-default | 19.111.384 | `8b8b691eee73512ac5d0054f0b0cf72faf56abd60bce5f4b851b6ee6d81498f2` |
| containerd | 13.229.680 | `3181553d12d45d0e1f303c5bf0a489ecdf60931941796c40d98fff667c9c1c36` |
| docker-one-shot | 15.632.648 | `c738aa2bf60a5a2ecfd78922dc3aaab0ed17afa2ddf88cc65241a664c081ccd8` |
| forecasting-wasm | 9.592.216 | `564cb350f03c7207dd81446af4c0a5bb0e489e22fd63dc69c3c172d34848aa66` |
| kubernetes-autoscaler | 18.703.672 | `a22cfac2a1f6bc44513fbfead7c642c2674e2cd5b0d1345bd78aaf215ad92738` |
| p2p-discovery | 10.891.896 | `441ccec885b719dc19b32b5568432835b5766765fe9739476d849c34b1591c6a` |

L’archivio Docker one-shot è di 18.933.248 byte, SHA-256
`7fcfa2f510860c3aac3962677636d1c255ca8670b95878592d252a05de69bf37`.
Il binario incorpora gli stessi 125.540 byte di OpenAPI già verificati
via HTTP, comprese le dieci operazioni one-shot.
[Procedura di packaging e prova del bundle](composition-progress.md#bundle-locale-docker-one-shot).

## Evidenze di accettazione

- 1.750 test passati in 78 suite del workspace, 19 ignorati. L’inventario
  sul riferimento Java verifica 40 fixture di contratto, 15 scenari M2
  e 72 chiavi di configurazione. Il confronto Git conferma SDK invariati.
- `exec get` ed `exec watch` riproducono lo stdout di Java. Il confronto
  con Jackson include offset orario, epoch decimale negativo e campi
  sconosciuti. [CLI in release](cli-progress.md#verifica-della-cli-in-release).
- Il core finale ha lo stesso SHA-256 del core misurato nel carico
  nominale, con 7,95 MiB di picco RSS mediano e 209.999 richieste
  consegnate riuscite. Otto drain tornano a zero. Il verdetto nominale
  stretto resta inconclusivo per uno slot tardivo scartato dal generatore.
  Una prova finale con lo SDK Python originale ha verificato 480 callback,
  480 replay e il drain. I casi a payload grandi hanno un profilo edge
  opzionale misurato separatamente. [Misure e condizioni](composition-progress.md#stress-locale-del-core-release).
- Docker rootless locale ha verificato lo scheduling V1 e l’inoltro
  V1 e V2 con il workload SDK originale. L’output è 42 e la pulizia
  lascia zero repliche gestite. Il lifecycle di Docker, Podman e
  containerd ha prove native dedicate. Kubernetes ha superato la prova
  release con 20 invocazioni su catalogo persistente e 20 su catalogo
  volatile, usando un’API simulata su loopback. Il picco locale è di
  14.656 KiB. [Prove per provider](../ROADMAP.md#stato-e-responsabilità).
- I controlli architetturali passano 2.501 grafi Cargo Linux x86_64
  e le dieci regole sorgente configurate. Passano anche 11 fixture
  delle dipendenze e 20 test del checker sorgente, incluse violazioni
  intenzionali. Il build core esclude le dipendenze Kubernetes. La
  scansione statica lascia 8.780 riferimenti irrisolti nel report.
  Macro, codice generato e dipendenze di test hanno il perimetro
  descritto nel [contratto architetturale](../architecture/README.md).
  Ownership, lock e lifecycle sono coperti dalla revisione e dai test
  mirati. Clippy stretto passa sui target normali del workspace e su
  tutti i target di CLI e `xtask`. I 20 avvisi rimanenti nei target di
  test del control plane sono registrati come [A9](../architecture/debt.md).

```sh
cargo test --workspace --locked --offline
cargo fmt --all -- --check
cargo clippy --workspace --locked --offline -- -D warnings
sh scripts/check_architecture.sh target/architecture
python3 scripts/check_contract_inventory.py --source /path/to/java-reference
cargo run -p xtask --locked -- modules list
cargo run -p xtask --locked -- build --preset core --profile release --output artifacts/core
```

NanoLab è rinviato per decisione dell’utente. Il supporto Kubernetes
per le credenziali `exec` è verificato localmente. Il vecchio
`auth-provider` è rifiutato esplicitamente ed esula dall’uso dimostrato
nel [perimetro NanoFaaS](../reviews/2026-12-04-kubernetes-product-scope.md).
Le prove Kubernetes rimangono limitate all’API simulata. I bug Java
riprodotti sono collegati alle revisioni e alle regressioni pertinenti
nel [registro del porting](../ROADMAP.md).
