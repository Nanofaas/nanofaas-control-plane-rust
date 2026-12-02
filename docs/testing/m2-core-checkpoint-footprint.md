# Misura intermedia del core M2

Il core release al commit `8e63f8c5604a82558f419a6cf901137416c0b728`
occupa **7.6016 MiB (7.970.832 byte)**. La prova locale breve ha osservato un
picco RSS/HWM di **6.7031 MiB (7.028.736 byte)**. Il port è ancora parziale:
questa misura non chiude M2 e non comprende moduli opzionali.

## Artefatto e protocollo

Build da worktree pulito, preset `core`, profilo Cargo `release`, Rust 1.100.1,
`x86_64-unknown-linux-gnu`, TLS Rustls, nessun modulo opzionale. SHA-256 binario:
`8889fc0ffae0463211b09ea9f0b365d324f90511a29c03dcc7d4d0b8583b92fc`.
La [sintesi verificabile](m2-core-checkpoint-smoke.json) conserva hash del
manifest, report originale e strumenti, parametri e risultati. Le due librerie
condivise osservate (`libc` e loader) occupano separatamente 2.141.232 byte su
disco; non sono incluse nella dimensione dell’eseguibile. Host Linux con 40 CPU
visibili e circa 376,56 GiB RAM, senza limite cgroup di CPU/memoria: non hardware edge.

Una prova con processo fresco: 1 secondo idle, 2 secondi a 10 richieste/s,
concorrenza del driver 2; poi un ciclo di 2 secondi a 10 richieste/s.
Input/output JSON da 1 KiB; upstream locale con ritardo di 5 ms.
Catalogo volatile e metriche `soak`. Campionamento ogni 100 ms.

Entrambi i carichi hanno inviato e completato 20 richieste, senza errori,
rifiuti o richieste residue. L'upstream ha ricevuto 42 richieste valide,
incluse due sonde. Picchi RSS del server: 6.5898 MiB nella prima prova,
6.7031 MiB nel ciclo. Nessun errore di campionamento o lettura metriche.

Entrambi i drain, dopo circa 30 secondi (TTL 30 s, tolleranza 1 s), hanno
raggiunto zero per `execution_in_flight_records`, `execution_store_size`,
`execution_waiters_retained`, `invocation_canonical_input_bytes` e
`invocation_execution_reservations`. Questi contatori descrivono risorse
logiche: non dimostrano che tutta la memoria o tutte le connessioni fisiche
siano state rilasciate.

## Riproduzione

Da un checkout pulito del commit indicato, con toolchain disponibile:

```bash
CARGO_NET_OFFLINE=true cargo run -p xtask --locked --offline -- build \
  --preset core --profile release --output artifacts/m2-core-checkpoint
python3 scripts/measure_local.py \
  --binary artifacts/m2-core-checkpoint/nanofaas-control-plane \
  --manifest artifacts/m2-core-checkpoint/artifact-manifest.json \
  --output artifacts/footprint/m2-core-checkpoint-smoke --smoke
```

Il report originale locale si trova in
`artifacts/footprint/m2-core-checkpoint-8e63f8c-smoke/report.json`.
`conclusive: true` vale esclusivamente per il protocollo smoke abbreviato.
Non è un test prolungato, di saturazione, TLS sotto carico o su hardware edge.
Non si ricava un miglioramento percentuale rispetto alla baseline M1: il
carico è diverso. Pool HTTP, budget aggregati e resto del port richiedono
ancora implementazione e una nuova misura completa.
