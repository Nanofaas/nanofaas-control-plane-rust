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

## Nuova misura del core al 2026-12-05

Il commit `32f62517f7706de6730dd3cb1768300a80bfc005` produce un eseguibile
release di **7.576.408 byte (7,23 MiB)** su Linux x86-64, con
SHA-256 `3e9aeb7ee0316147d9e849e19492f0f2d225c4638ea50508bd77d6a26c678018`.
In tre processi con 64 funzioni EXTERNAL inattive e metriche BASIC, le mediane
RSS sono **5,08 MiB** all’avvio, **5,61 MiB** dopo le registrazioni e
**5,70 MiB** dopo lo scrape. Il massimo osservato durante i tre scrape
è **5,72 MiB**. Le misure riguardano il processo core in questa prova breve.

Lo stesso eseguibile passa i sette scenari locali di
`check_core_workload_local.py`. I casi includono un’attesa scaduta con
tentativo ancora attivo, replay, quota di esecuzioni e retry verso un
upstream loopback. Il precedente protocollo RSS resta separato da queste
invocazioni.

```bash
cargo build --locked --offline --release --no-default-features \
  -p nanofaas-control-plane --bin nanofaas-control-plane
python3 scripts/check_core_workload_local.py \
  --binary target/release/nanofaas-control-plane --composition core
python3 scripts/measure_timer_profiles_local.py \
  --binary target/release/nanofaas-control-plane --composition core \
  --functions 64 --repeats 3 --profiles basic
```

Il pacchetto core prodotto da `xtask` sullo stesso sorgente ha superato
anche il [protocollo smoke M2](m2-core-checkpoint-footprint.md). La prova
e il ciclo hanno completato 20 richieste ciascuno, a 10 richieste/s, senza
errori, rifiuti o richieste residue. I cinque contatori del drain sono
tornati a zero in circa 30 secondi in entrambi i casi. Il picco RSS/HWM
del control plane è stato **5,54 MiB** nella prova e **5,56 MiB** nel ciclo.
L’eseguibile assemblato pesa 7.576.376 byte, con SHA-256
`424afce6e144e1698cb87d4c9f10b7b401beaaafbcddb495aba9639155151d5a`.
Per ripetere la misura con l’ambiente usato per la build, avviare
`measure_local.py` con `env -u NANOFAAS_ROOT`.
