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
