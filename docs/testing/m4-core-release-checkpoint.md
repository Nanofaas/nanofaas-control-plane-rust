# M4 — Checkpoint release del core e delle code

Diagnostico locale sul commit pulito `46c82bc`, 2026-12-03.
[Manifest, misure e hash](m4-core-release-checkpoint.json).
Il codice Kubernetes è ancora privato e compilato solo nei test: questi numeri
non misurano il provider né certificano il port completo.

| Artefatto release | Byte | MiB |
|---|---:|---:|
| Core, nessun modulo opzionale | 7.531.944 | 7,18 |
| async-queue + sync-queue + concurrency-control | 8.010.440 | 7,64 |

Rispetto al checkpoint `766810a`, gli eseguibili crescono rispettivamente di
15.168 e 7.584 byte. Sono esclusi CLI, librerie dinamiche e immagine distribuita.
La build usa Cargo locked/offline e verifica sorgente pulita, composizione e
hash del binario. Sono passati il controllo BASIC del core, i 15 scenari locali
del controller e la verifica dei 262 file SDK invariati.

## Core BASIC

Tre processi nuovi, ciascuno con 64 funzioni EXTERNAL inattive e una lettura
completa delle metriche. Mediane RSS: **4,96 MiB all'avvio**, **5,48 MiB dopo la
registrazione**, **5,58 MiB dopo lo scrape**. Nessuna invocazione o contatto con
l'endpoint delle funzioni. Questo protocollo breve non include cicli di rimozione.

## Code e controller

Stesso protocollo del precedente checkpoint: tre processi per profilo, cinque
cicli per processo, 64 funzioni per ciclo nelle cinque modalità di controllo.
Nove processi, 45 cicli, 2.880 registrazioni e altrettante rimozioni. Dopo ogni
rimozione sono verificati catalogo vuoto e scomparsa delle metriche per funzione.
Le funzioni restano inattive: non è una misura del carico di invocazioni.

Mediane RSS in MiB:

| Profilo | Registrate, ciclo 1 | Registrate, ciclo 5 | Rimosse, ciclo 5 |
|---|---:|---:|---:|
| BASIC | 6,07 | 6,23 | 6,23 |
| ADVANCED | 6,46 | 11,24 | 11,27 |
| SOAK | 6,42 | 11,24 | 11,24 |

Il massimo RSS osservato durante gli scrape è **11,29 MiB**. Non è un picco
campionato continuamente né un HWM. Gli scrape dettagliati sono circa 4,69 MiB;
BASIC circa 90 KiB. L'RSS può restare maggiore dopo la rimozione anche quando
catalogo e metriche sono vuoti: questa prova non distingue memoria trattenuta
dall'allocatore da altri costi e non dimostra una perdita.

Poll diagnostico 50 ms e assestamento 150 ms. ADVANCED/SOAK verificano una decisione
per ognuna delle 64 funzioni; BASIC esclude quei gauge e non prova che ogni
decisione sia già avvenuta al checkpoint. Host Linux di sviluppo, nessuna VM;
nessuna certificazione su hardware edge, throughput, soak o runtime container.

## Riproduzione

Da un checkout pulito del commit, con toolchain configurata:

```bash
CARGO_NET_OFFLINE=true cargo run -p xtask --locked --offline -- build \
  --preset core --profile release --output artifacts/core-checkpoint-new
CARGO_NET_OFFLINE=true cargo run -p xtask --locked --offline -- build \
  --modules async-queue,sync-queue,concurrency-control \
  --profile release --output artifacts/controller-checkpoint-new
python3 scripts/check_function_timers_local.py \
  --binary artifacts/core-checkpoint-new/nanofaas-control-plane \
  --composition core --case zero_basic
python3 scripts/check_concurrency_control_local.py \
  --binary artifacts/controller-checkpoint-new/nanofaas-control-plane --composition both
python3 scripts/measure_timer_profiles_local.py \
  --binary artifacts/core-checkpoint-new/nanofaas-control-plane \
  --composition core --functions 64 --repeats 3 --profiles basic
python3 scripts/measure_concurrency_profiles_local.py \
  --binary artifacts/controller-checkpoint-new/nanofaas-control-plane \
  --composition both --functions 64 --repeats 3 --cycles 5
```
