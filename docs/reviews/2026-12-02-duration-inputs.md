# Review indipendente — M2 Task 5b3b

Baseline Rust: `2714d5a`; riferimento Java invariato:
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
DeepSeek ha implementato la consegna via Claude Code, effort `xhigh`;
Codex ha verificato codice, fonti, oracoli e integrazioni locali.

**Esito: consegna 5b3b accettata.**

## Cambiamento

Cinque proprietà canoniche di durata (TTL, sync TTL, vita massima e due
backoff) si aggiungono ai venti input già accettati. `Duration` conserva i
nanosecondi; il dump espone `{secs,nanos}`. I flag Rust in millisecondi
restano alias, con precedenza CLI > ambiente > default. Gli SDK non cambiano.
Il resolver mantiene il confronto Java in millisecondi troncati, mentre
retention e retry mantengono la precisione piena.

## Correzioni emerse dalla revisione

- La conversione non equivale alla validità all'avvio: `IdempotencyStore`
  Java chiama `toNanos()` su TTL/vita massima. Il controllo del range viene
  dopo normalizzazione e clamp di sync TTL; non si applica ai backoff.
- Caffeine 3.3.1 limita la scadenza variabile a `Long.MAX_VALUE >> 1`
  nanosecondi. Outcome e binding applicano quel limite; la vita del record
  in-flight, basata su scadenza fissa, resta distinta. Il piccolo helper
  nativo non introduce una dipendenza Caffeine né un framework cache.
- La documentazione dell'adattatore di misura non promette precisione
  arbitraria dei float Python. La configurazione/runtime Rust restano esatti.
- Il comando di riproduzione dell'oracolo include Spring Core e logging,
  oltre a Boot; solo JAR binari, nessuna compilazione implicita dei sorgenti.

Il parser è stato confrontato con i 58 casi originali e altri 134 casi
indipendenti. Entrambi i corpus sono stati rigenerati col vero convertitore
Boot/JDK e coincidono byte per byte con i file versionati. Il secondo corpus
copre componenti ISO opzionali, segni, ordine, frazioni e overflow. È copertura
finita, non una prova esaustiva. Un probe sul vero Caffeine, con ticker
controllato, verifica separatamente scadenza variabile e fissa.

## Verifiche locali

- Workspace: **412 passati, 0 falliti, 2 ignorati**; i due test CLI ignorati
  sono stati eseguiti separatamente e passano.
- Cinque test indipendenti con processi reali: precisione, precedenze,
  normalizzazione, confronto del resolver, range e clamp prima del range.
  Le prove RED iniziali documentano rifiuto delle proprietà non implementate
  e mancato rifiuto del TTL sopra il range Java, prima delle correzioni.
- Test indipendente con clock controllato: il record in-flight sopravvive
  al limite della cache variabile e scade esattamente al proprio limite.
- HTTPS: tre casi; SDK Rust: tre casi; SDK Python: tre casi con callback,
  retry e replay idempotente. Tutti passati.
- `fmt`, `clippy --all-targets -D warnings`, inventario dei 40 contratti,
  15 scenari M2 e 72 chiavi passati; 52 test dell'inventario e 8
  dell'orchestratore di misura passati.
- OpenAPI incrementato a `5b3b`: tre test core e quattro con metadata
  passati dopo la modifica documentale; nessun cambiamento al runtime dopo
  la suite completa.
- Hash dei 262 file SDK tracciati invariati. Nessuna VM e nessuna esecuzione
  applicativa sul server di inferenza.

I log locali usano il prefisso `.local/m2-task5b3b-`; gli oracoli e le loro
provenienze sono in `tools/java-oracles/`. L'incremento non chiude tutta la
configurazione 5b3, i budget aggregati 5c o M2 e non produce una nuova misura
ufficiale del footprint.
