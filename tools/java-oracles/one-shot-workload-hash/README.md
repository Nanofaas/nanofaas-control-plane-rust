# Hash di calibrazione delle ricette one-shot

`recipes.tsv` contiene sei input. `one-shot-workload` è il payload
indicato nel README della funzione, condiviso dalle ricette locali
JVM e Native. Gli altri cinque provengono dai campi
`functions.*.input` dell’inventario multifunzione
`docs/experiments/one-shot-budgets-2026-10-13/inventory.json`.
Entrambe le fonti sono fissate al commit Java
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`.

`run.sh` compila il lettore e il modello RawJson originali. Poi usa lo
stesso mapper di `PlanRouter` per registrare SHA-256 e byte canonici.
La baseline locale usa Temurin 25.0.5.1+2, Jackson core e databind
3.1.8 e annotations 2.21.

Dalla radice del port, con `java` e `javac` nel PATH e i tre JAR nel
classpath, riprodurre le osservazioni e confrontare il file.

```sh
sh tools/java-oracles/one-shot-workload-hash/run.sh "$JACKSON_CLASSPATH" > /tmp/one-shot-workload-hash.tsv
diff -u tools/java-oracles/one-shot-workload-hash/results.tsv /tmp/one-shot-workload-hash.tsv
cargo test --locked --offline -p nanofaas-control-plane --lib offload_workload_hash
```

I sei input usano chiavi ASCII e numeri interi. Restano aperte
serializzazione dei decimali, ordinamento delle chiavi Unicode
e corrispondenza dei limiti dei parser per profili Java arbitrari.
Il port ordina le chiavi degli oggetti piatti delle ricette e conserva
i valori scalari originali tramite serde JSON. Gli input con oggetti
o array annidati vengono rifiutati da questo percorso. Nessun secondo
parser o nuova dipendenza Cargo.

Il port rifiuta l’overflow numerico che in Java può produrre
l’hash della stringa `"Infinity"` o `"-Infinity"`.
[Issue Java #331](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/331)
