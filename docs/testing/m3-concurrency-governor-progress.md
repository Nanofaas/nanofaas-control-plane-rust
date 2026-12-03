# M3 — Controller di concorrenza

Data: 2026-12-03. **Implementazione accettata dopo revisione indipendente.**
[Revisione](../reviews/2026-12-03-concurrency-governor-root-review.md) e
[risultati esatti](m3-concurrency-governor-verification.json).

Il modulo opzionale `concurrency-control` comprende tutte le cinque modalità,
usa code e timer reali e applica D21/D22 senza cambiare gli SDK. È selezionabile
con `async-queue`, `sync-queue` o entrambe. Il core non abilita moduli per default.

```bash
cargo build -p nanofaas-control-plane --locked --offline \
  --features async-queue,sync-queue,concurrency-control
python3 scripts/check_concurrency_control_local.py \
  --binary target/debug/nanofaas-control-plane --composition both
```

Il checker richiede un binario compilato con le feature corrispondenti e usa
solo processi e HTTP locali. `--composition async` e `sync` verificano le altre
composizioni; i singoli scenari sono selezionabili con `--case`.

| Proprietà canonica | Default e conversione |
|---|---|
| `nanofaas.concurrency-control.poll-interval-ms` | Long nullable; positivo, altrimenti 5000; conversione in ns saturata come Java |
| `nanofaas.concurrency-control.default-target-in-flight-per-pod` | Integer nullable; positivo, altrimenti 2; fallback del coordinator, non override dell'inizializzazione ADAPTIVE |
| `nanofaas.concurrency-control.total-budget` | Integer nullable; positivo, altrimenti max(8, processori visibili × 4) |

Sono disponibili le forme CLI canoniche e le variabili d'ambiente secondo il
binding già adottato. Un valore vuoto applica il default; soli spazi, tipo
errato e overflow sono errori. Senza il modulo, le proprietà vengono rifiutate
esplicitamente. Non viene introdotto il limite globale ai dispatch fisici D15.

Verifica finale: sette composizioni valide, vincolo di dipendenza dalle code,
metadata/OpenAPI, Clippy/fmt, 45 prove HTTP del controller, 68 dei timer,
regressioni code/TLS/SDK e 262 file SDK invariati. Stato e decisioni sono liberati
alla rimozione, mentre le chiamate fisiche già partite possono drenare.

L'autoscaler e i provider gestiti restano aperti. Il modulo non simula repliche
Kubernetes o runtime container mancanti. Questo checkpoint non certifica il
footprint del port completo; la misura release è separata.

Il [checkpoint release](m3-concurrency-governor-release-diagnostic.md) è ora
accettato sul commit `766810a`: 7,63 MiB con entrambe le code e il controller.
Il report distingue esplicitamente registrazione/scrape, memoria osservata e
verifiche ancora necessarie per il port completo.
