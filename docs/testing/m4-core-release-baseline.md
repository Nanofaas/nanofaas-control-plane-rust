# Baseline release core durante M4

Il binario release core al commit `b552a53` pesa **7.550.040 byte**
(7,20 MiB). La prova locale usa Rust 1.100.1, Linux x86_64 GNU, profilo
`release`, TLS compilato con rustls e trasporto HTTP su loopback. Il processo
mappa il loader e libc, per 2.141.232 byte complessivi di librerie su disco.

| Misura sul processo control plane | Byte |
|---|---:|
| RSS massimo a riposo | 5.877.760 |
| RSS massimo durante il carico | 5.906.432 |
| RSS massimo incluso il drain | 5.910.528 |
| Picco di memoria secondo il kernel | 5.910.528 |

Lo smoke test usa una funzione EXTERNAL, il catalogo in memoria e un upstream
locale da 5 ms. In una prova da 2 secondi a 10 richieste/s, tutte le 20 risposte
sono arrivate con il risultato atteso. Il drain dei contatori osservati si è
concluso in 30,03 secondi. Questi risultati coprono una sola prova breve su host
di sviluppo. Il profilo Kubernetes richiede una misura dedicata.

Eseguire da un worktree pulito di `b552a53` con la toolchain locale:

```bash
CARGO_NET_OFFLINE=true cargo run --locked --offline -p xtask -- build \
  --preset core --profile release --output artifacts/m4-core-baseline-b552a53
python3 scripts/measure_local.py \
  --binary artifacts/m4-core-baseline-b552a53/nanofaas-control-plane \
  --manifest artifacts/m4-core-baseline-b552a53/artifact-manifest.json \
  --output artifacts/footprint/m4-core-baseline-b552a53 --smoke
```

SHA-256 del binario misurato:
`b186188db4a5e0f37b390fc2c2c91ac941ad02b1348ba48a28d830efeae9e238`.
Il manifest conferma il commit e l'elenco vuoto dei moduli.
