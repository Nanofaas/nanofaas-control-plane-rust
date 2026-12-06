# Misura intermedia del trasporto HTTP M2

Il core release al commit `53ab66ab9d69164421399b0c1fba3c6cfc6cc0ee`
occupa **7,05 MiB (7.394.184 byte)**. La prova locale breve ha osservato un
picco RSS/HWM massimo di **5,28 MiB (5.533.696 byte)**. Il port è ancora
parziale: nessun modulo opzionale, nessuna chiusura M2 o accettazione nominale.

## Artefatto e protocollo

Build tramite xtask da worktree pulito, preset `core`, profilo Cargo `release`,
Rust 1.100.1, x86_64-unknown-linux-gnu, Rustls. SHA-256 binario:
`76d2e35004eae17c9bc804908484a675807d1e29a0047d5a663009154e31fd15`.
La [sintesi verificabile](m2-http-transport-smoke.json) conserva hash del
manifest, report originale e strumenti, oltre ai parametri e ai risultati.
Le librerie condivise osservate (libc e loader) occupano separatamente
2.141.232 byte su disco. Host Linux con 40 CPU visibili e circa 376,56 GiB RAM,
senza limiti cgroup di CPU/memoria: non hardware edge.

Protocollo smoke invariato rispetto al precedente controllo intermedio:
1 secondo idle, 2 secondi a 10 richieste/s, concorrenza del driver 2;
un ulteriore ciclo di 2 secondi a 10 richieste/s. Input/output JSON da 1 KiB,
upstream HTTP locale con ritardo 5 ms, catalogo volatile, metriche soak,
campionamento ogni 100 ms. La durata del campionamento include i drain.

Entrambi i carichi hanno inviato e completato 20 richieste, senza errori,
rifiuti o richieste residue. L’upstream ha ricevuto 42 richieste valide,
incluse due sonde. Picco RSS/HWM della prima prova 5.533.696 byte, del ciclo
5.439.488 byte; nessun errore di campionamento o lettura delle metriche.

Entrambi i drain, dopo circa 30 secondi (TTL 30 s, tolleranza 1 s), hanno
raggiunto zero per execution_in_flight_records, execution_store_size,
execution_waiters_retained, invocation_canonical_input_bytes e
invocation_execution_reservations. Questi contatori descrivono risorse
logiche: non certificano la restituzione di tutta la memoria o l’assenza di
connessioni fisiche mantenute dal pool.

## Riproduzione e limiti

Da un checkout pulito del commit indicato, con la toolchain disponibile:

```sh
CARGO_NET_OFFLINE=true cargo run -p xtask --locked --offline -- build \
  --preset core --profile release --output artifacts/m2-http-transport
python3 scripts/measure_local.py \
  --binary artifacts/m2-http-transport/nanofaas-control-plane \
  --manifest artifacts/m2-http-transport/artifact-manifest.json \
  --output artifacts/footprint/m2-http-transport-smoke --smoke
```

Il report originale locale si trova in
`artifacts/footprint/m2-http-transport-53ab66a-smoke/report.json`.
`conclusive: true` vale solo per questo protocollo abbreviato. Non è una
prova prolungata, di saturazione, di TLS sotto carico o del port completo.
Non attribuiamo la variazione rispetto alla misura precedente a una singola
modifica: tra i due commit sono cambiati anche altri componenti. Restano da
completare lifecycle del pool, configurazione, budget aggregati e moduli.

## Verifica breve del core corrente

Il 6 dicembre, il core release del commit `9c69d88` si assembla senza moduli
opzionali per `x86_64-unknown-linux-gnu`. Il binario pesa 7,23 MiB
(7.578.632 byte) e il server raggiunge 5,66 MiB di picco RSS tra prova e
ciclo. Entrambe le fasi completano tutte le 20 richieste a 10 richieste/s
con concorrenza 2, senza errori o rifiuti. Nei due drain, tutti e cinque i
gauge monitorati tornano a zero in circa 30 secondi. Il picco RSS della
prova è 5,49 MiB, con p99 di 7,26 ms nel solo campione di 20 richieste.

Il binario ha SHA-256
`7f66a5c1815cab301fee37403e3c223d8b583047e9a13cf9f855c8a31902af4a`.
Per riprodurre la misura, usa i comandi sopra dal commit indicato. Se
l’ambiente di sviluppo imposta variabili NanoFaaS estranee al profilo,
esegui il comando di misura con `env -i PATH="$PATH" LANG=C.UTF-8`.
Il report è conclusivo per la prova breve. Il protocollo nominale e il
footprint dei profili con moduli richiedono misure distinte.

## Ripetizione del protocollo nominale

Lo stesso binario `9c69d88` completa tre prove da 600 secondi e cinque
cicli da 60 secondi, a 100 richieste/s, con concorrenza 16 e un upstream
locale da 5 ms. Risponde senza errori o rifiuti a tutte le 209.999 richieste
inviate. Il driver salta un solo invio nella seconda prova, quindi
il protocollo nominale resta inconclusivo. Tutti gli otto drain riportano
a zero i cinque gauge monitorati in circa 30,5 secondi. Il picco RSS
mediano del server fra le tre prove è 8,04 MiB.

Per riprodurre le tre prove e i cinque cicli, esegui il comando di misura
della sezione precedente senza `--smoke` e con una directory di output
distinta. Il report registra le richieste offerte, inviate e completate
separatamente.
