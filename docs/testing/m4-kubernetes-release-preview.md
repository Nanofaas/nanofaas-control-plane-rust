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
