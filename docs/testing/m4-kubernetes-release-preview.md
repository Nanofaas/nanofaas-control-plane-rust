# Prima misura release del provider Kubernetes

Il binario release di sviluppo con `k8s-deployment-provider` pesa **17.925.928
byte** (17,10 MiB) su Linux x86_64 GNU. SHA-256 della build misurata
`5cb2ba34e8c7ed8e4dbd232135c51dcf25c75ae53e32e2630bc3689f7e8de0ad`.
La misura precede il congelamento del wiring e va ripetuta sull'artefatto con
manifest di distribuzione.

| Profilo catalogo | RSS massimo a riposo | RSS massimo sotto carico | VmHWM al termine del carico |
|---|---:|---:|---:|
| Persistente | 13.612 KiB | 13.624 KiB | 13.624 KiB |
| In memoria | 13.420 KiB | 13.432 KiB | 13.432 KiB |

Il test campiona `/proc/<pid>/status` del control plane dopo una prima
invocazione di riscaldamento. Esegue un secondo di riposo e poi 20 invocazioni
seriali, avviate ogni 100 ms. Verifica il risultato di tutte le richieste.
Il server Kubernetes simulato mantiene aperto il watch e annuncia una sola
replica su loopback. Il gestore risponde con due byte. I campioni a riposo e
sotto carico sono massimi osservati nel test, mentre VmHWM è il picco del
kernel dall'avvio del processo. Il carico differisce da quello della
[baseline core](m4-core-release-baseline.md) per payload, latenza e modalità di
dispatch. Le cifre descrivono questo scenario breve su un host di sviluppo.

Per ripetere la misura con il binario release e le fixture locali:

```bash
cargo build --offline --locked --release --no-default-features \
  --features k8s-deployment-provider --target x86_64-unknown-linux-gnu \
  -p nanofaas-control-plane --bin nanofaas-control-plane
NANOFAAS_MEASURE_K8S_BINARY="$PWD/target/x86_64-unknown-linux-gnu/release/nanofaas-control-plane" \
  cargo test --offline --locked --no-default-features --features k8s-deployment-provider \
  -p nanofaas-control-plane --test catalog_restart \
  binary_kubeconfig_runs_managed_function_in_both_catalog_modes -- --nocapture
```

## Artefatto con manifest

`xtask build --modules k8s-deployment-provider --profile release` ha prodotto
l'artefatto locale in `artifacts/m4-k8s-release-729d673` dal worktree pulito
del commit `729d67352f3d6098f0501b33db634e06a6ad343a`. Il manifest identifica
Rust 1.100.1, Linux x86_64 GNU, rustls e il solo modulo richiesto. Ho verificato
commit, lista moduli e SHA-256 effettivo del binario
`ba334ad7e435c856fbce97cee1e36a41470009c0f0f331ec32757fa42a9c2638`.
La dimensione è **17.908.712 byte** (17,08 MiB).

| Profilo catalogo | RSS massimo a riposo | RSS massimo sotto carico | VmHWM al termine del carico |
|---|---:|---:|---:|
| Persistente | 13.732 KiB | 13.744 KiB | 13.744 KiB |
| In memoria | 13.396 KiB | 13.408 KiB | 13.408 KiB |

Lo stesso test locale ha superato il ciclo di vita in entrambi i profili
contro l'artefatto verificato. Le 20 invocazioni per profilo hanno restituito il
risultato atteso. I numeri valgono per il commit e il carico indicati sopra.

## Release con il controllo di proprietà del DELETE

La distribuzione del commit `4452a36a53db9e00560922178b455cafe9e24465`
include la verifica delle risorse salvate prima di inviare un DELETE e
le correzioni della revisione Clippy. Il manifest locale è in
`artifacts/m4-k8s-release-4452a36`. Sono stati verificati commit, lockfile,
moduli e SHA-256 `8d6e8de5c77c7d2a900d525bb99f88498f8b783f60520eca6db8b891237f70ac`.
Il binario pesa **17.910.104 byte** (17,08 MiB).

| Profilo catalogo | RSS massimo a riposo | RSS massimo sotto carico | VmHWM al termine del carico |
|---|---:|---:|---:|
| Persistente | 13.552 KiB | 13.564 KiB | 13.564 KiB |
| In memoria | 13.408 KiB | 13.420 KiB | 13.420 KiB |

Lo scenario di distribuzione ha completato 20 invocazioni per profilo
e il ciclo di vita della funzione su loopback. La suite HTTP precedente ha
verificato espressamente la conservazione del catalogo per un namespace
incoerente. [Regressione DELETE](../reviews/2026-12-04-kubernetes-delete-resource-identity.md)

## Release con autoscaler e coda sincrona

La [ricetta Kubernetes con autoscaler](../../recipes/kubernetes-autoscaler.yaml)
del commit `972760939c7b7a06115e5c76f96d7a1b26601eef` produce un binario di
**18.608.632 byte (17,75 MiB)** su Linux x86_64 GNU con Rust 1.100.1 e rustls.
Il manifest riporta gli stessi tre moduli richiesti ed effettivi. Sono stati
verificati commit, hash del lockfile e SHA-256 del binario
`a876b6829b4f86960f770039a16d5b16e97cbeba3550a8b6ccd3d1f26e748f01`.

| Catalogo | Picco RSS a riposo | Picco RSS sotto carico | VmHWM al termine |
|---|---:|---:|---:|
| Persistente | 13.960 KiB | 13.968 KiB | 13.968 KiB |
| In memoria | 13.840 KiB | 13.852 KiB | 13.852 KiB |

La prova del binario ha completato il ciclo di vita e 20 invocazioni per
profilo con l'API Kubernetes simulata su loopback. Le prove del risveglio
hanno esercitato readiness concorrente, scadenze individuali e un'unica
scrittura di scala. La prova separata di scale-to-zero ha verificato la sequenza
`1 → 0 → 1` in 62,40 s, finestra di inattività inclusa. Le misure di memoria
descrivono il carico breve. Il limite di età delle osservazioni riutilizzabili e
le metriche specifiche dell'autoscaler restano aperti.

```sh
artifact_dir="$PWD/artifacts/kubernetes-autoscaler"
CARGO_NET_OFFLINE=true cargo run --locked --offline -p xtask -- build --verify --profile release \
  --modules autoscaler,k8s-deployment-provider,sync-queue --output "$artifact_dir"
NANOFAAS_MEASURE_K8S_BINARY="$artifact_dir/nanofaas-control-plane" \
NANOFAAS_TEST_K8S_AUTOSCALER_BINARY="$artifact_dir/nanofaas-control-plane" \
  cargo test --locked --offline --no-default-features \
  --features autoscaler,sync-queue,k8s-deployment-provider -p nanofaas-control-plane \
  --test catalog_restart binary_kube -- --nocapture
NANOFAAS_TEST_K8S_AUTOSCALER_BINARY="$artifact_dir/nanofaas-control-plane" \
  cargo test --locked --offline --no-default-features \
  --features autoscaler,sync-queue,k8s-deployment-provider -p nanofaas-control-plane \
  --test catalog_restart binary_kubernetes_scale_zero_round_trip -- --ignored
```

### Release check after containerd scaling

The Kubernetes autoscaler recipe at `2f81c3e306e0500fc1a11397e29615274dde6572` produced an
18,685,080-byte executable. Its manifest recorded the three requested
modules as its effective module list. The release executable's SHA-256
was `9c2756049e8d8d04ebeeb8e13c22ed65da110ae4bf8b1dd894c9ccecc9b0889f`.

The five regular binary cases in the command above passed on loopback.
The explicitly enabled scale-to-zero test passed in 62.33 seconds.
It uses the production autoscaler idle window and a simulated Kubernetes
API in the local test process.
