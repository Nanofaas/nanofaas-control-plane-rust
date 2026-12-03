# Ordine dell'ambiente funzione: incremento accettato

Accettato dopo revisione indipendente il 2026-12-03. API, resolver, risposta,
CLI JSON/YAML e catalogo conservano ora l'ordine di inserimento di `env`.
È una preparazione del provider Kubernetes: non implementa ancora il provider
né D23. Gli SDK restano invariati.

## Problema e soluzione

L'[oracolo Java](2026-12-03-kubernetes-builders-root-review.md) conserva
l'ordine del binding e dell'array ambiente del Deployment. Il core Rust
verificato `766810a`, invece, trasformava `Z_BASE,A_USE` in `A_USE,Z_BASE`,
sia alla registrazione sia dopo un vero riavvio del processo.

I campi ambiente condividono ora `FunctionEnv`, un alias di `IndexMap` con
serde. Uguaglianza delle mappe, valori e forma JSON restano invariati; chiavi
ripetute nell'ambiente mantengono la prima posizione e l'ultimo valore.
Gli altri campi tipizzati con `BTreeMap` rimangono ordinati alfabeticamente.

Nella CLI è sufficiente la feature standard `serde_json/preserve_order`:
`parse_spec`, `parse_yaml_spec` e la conversione esatta delle quantità CPU
sono rimasti identici al codice precedente. La prima proposta di DeepSeek
riscriveva il parser e introduceva un deserializzatore personalizzato. Il
confronto indipendente ha riprodotto tre nuovi rifiuti su chiavi JSON/YAML
ripetute; la soluzione finale elimina quel codice e conserva i casi accettati.

La feature è dichiarata soltanto nella dipendenza CLI. Cargo la unifica
quando compila l'intero workspace; il core compilato separatamente non la
abilita. Entrambi i contesti sono stati verificati. Il core aggiunge tre
pacchetti normali (`indexmap`, `equivalent`, `hashbrown`), passando da 99 a
102; `foldhash` viene aggiunto al lockfile per il percorso CLI. Non è una
modifica a costo zero e non è stata effettuata una nuova misura release.

## Verifica indipendente

- Workspace: 883 test passati, 3 ignorati.
- Core isolato: 774 passati, 1 ignorato.
- Entrambe le code con controller: 866 passati, 1 ignorato.
- Formattazione e Clippy all-targets sul workspace e sulla composizione con controller.
- CLI JSON/YAML → registrazione → catalogo → arresto e riavvio → GET: ordine conservato in entrambe le direzioni.
- Regressioni del catalogo: 16 registrazioni concorrenti, errore di salvataggio, no-op e cancellazione persistente.
- Confronto di 12 casi CLI prima/dopo: stessi rifiuti e valori inviati, inclusi duplicati, CPU quotata, precisione lunga ed esponente `1e400`.
- SDK Rust e Python originali: tre casi ciascuno; 262 file verificati, zero modifiche o file mancanti.

Il sorgente è rimasto identico durante i controlli del revisore. Una
compilazione del core è stata interrotta dal disco pieno: dopo aver rimosso
vecchie cache ricostruibili, i controlli mancanti sono stati rieseguiti con
successo. Nessun errore di compilazione dovuto allo spazio è contato come test
passato. [Evidenza e hash](../testing/m4-function-environment-order-verification.json).

Per riprodurre le prove mirate:

```bash
cargo test --workspace --locked --offline
cargo test -p nanofaas-control-plane --no-default-features --locked --offline
cargo build -p nanofaas-cli --locked --offline
cargo build -p nanofaas-control-plane --no-default-features --locked --offline
python3 scripts/check_environment_order_local.py
python3 scripts/check_catalog_process_local.py
```

Il [piano](../superpowers/plans/2026-12-03-ordered-function-environment.md)
resta limitato all'ordine dell'ambiente. M4 e il port completo restano aperti.
