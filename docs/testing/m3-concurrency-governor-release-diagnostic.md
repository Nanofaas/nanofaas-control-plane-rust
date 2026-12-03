# M3 — Checkpoint release del controller

Data: 2026-12-03. **Diagnostico locale accettato**, non certificazione del port
completo. Sorgente pulita: `766810a081e8dc8b57d4c247db3c11cab18529d0`.
[Manifest, misure e prove esatte](m3-concurrency-governor-release-diagnostic.json).

| Artefatto release | Byte | MiB |
|---|---:|---:|
| Core, nessun modulo opzionale | 7.516.776 | 7,17 |
| async-queue + sync-queue + concurrency-control | 8.002.856 | 7,63 |

Il secondo artefatto è 62.448 byte più grande del precedente checkpoint con le
sole code (`4b58f47`, 7.940.408 byte). La composizione è esatta e non contiene
nuove dipendenze. I valori escludono librerie dinamiche, immagine distribuita e
CLI. La fattibilità resta distinta dall'accettazione dell'intero port.

Sul release sono passati i 15 scenari indipendenti del controller, tre controlli
HTTPS e tre scenari per ciascuno degli SDK Rust/Python; il core ha superato
l'avvio e il controllo BASIC a timer zero. I 262 file SDK restano invariati.

## Protocollo memoria

Tre processi nuovi per profilo BASIC/ADVANCED/SOAK: nove processi, cinque cicli
ciascuno. Ogni ciclo registra 64 funzioni EXTERNAL inattive, distribuite fra le
cinque modalità, legge le metriche e rimuove tutte le funzioni. Totale: 45 cicli,
2.880 registrazioni e altrettante rimozioni. Nessuna invocazione o contatto con
l'endpoint delle funzioni.

Il poll diagnostico è 50 ms, con attesa di assestamento di 150 ms. In ADVANCED e
SOAK lo scrape conferma una decisione per tutte le 64 funzioni; BASIC esclude
questi gauge, quindi in quel profilo l'attesa non prova che ogni decisione sia
già avvenuta al checkpoint. Dopo ogni rimozione sono verificati catalogo vuoto
e assenza delle famiglie metriche delle funzioni.

Mediane di tre processi, in MiB RSS:

| Profilo | Registrate, ciclo 1 | Registrate, ciclo 5 | Rimosse, ciclo 5 |
|---|---:|---:|---:|
| BASIC | 6,04 | 6,20 | 6,20 |
| ADVANCED | 6,44 | 11,28 | 11,29 |
| SOAK | 6,44 | 11,21 | 11,23 |

Gli scrape dettagliati occupano circa 4,69 MiB di risposta, contro circa 90 KiB
in BASIC. Il massimo RSS osservato durante le letture a blocchi è 11,31 MiB:
non è un picco campionato continuamente né un HWM. L'RSS resta più alto dopo
scrape ripetuti anche con catalogo e metriche svuotati; questa misura non
separa la memoria trattenuta dall'allocatore e non dimostra da sola una perdita.
Le prove di ownership verificano separatamente il rilascio dello stato alla
rimozione, inclusi i casi con vecchi trasporti ancora trattenuti.

Host Linux di sviluppo, non hardware edge vincolato. Nessuna misura di carico
invocazioni, CPU, throughput, soak, runtime container o Kubernetes in questo
protocollo; nessuna VM creata.

## Riproduzione

Da un checkout pulito del commit indicato, con la toolchain locale configurata:

```bash
CARGO_NET_OFFLINE=true cargo run -p xtask --locked --offline -- build \
  --modules async-queue,sync-queue,concurrency-control \
  --profile release --output artifacts/controller-release-new
python3 scripts/check_concurrency_control_local.py \
  --binary artifacts/controller-release-new/nanofaas-control-plane --composition both
python3 scripts/measure_concurrency_profiles_local.py \
  --binary artifacts/controller-release-new/nanofaas-control-plane \
  --composition both --functions 64 --repeats 3 --cycles 5
```

Il protocollo di misura è versionato nel commit del report, successivo al commit
runtime misurato; il suo hash esatto è nel JSON. I risultati grezzi restano locali.
