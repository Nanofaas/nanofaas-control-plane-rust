# M2 Task 5b3c1 — revisione del rate limiter

Il limite globale per secondo è verificato indipendentemente da Codex il
2026-12-02. DeepSeek ha implementato l'incremento tramite Claude Code con
`--effort xhigh`. Il riferimento Java resta
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; SDK e checkout Java non sono stati
modificati da questa consegna.

## Comportamento e revisione

`nanofaas.rate.max-per-second` e `NANOFAAS_RATE_MAXPERSECOND` controllano una
sola finestra globale di secondo Unix, condivisa da tutte le funzioni. Il
default è 1.000.000; zero e valori negativi sono validi e rifiutano le
invocazioni. Restano conversione signed int Java, precedenza CLI > ambiente,
ultima occorrenza CLI e soppressione di un ambiente invalido sostituito da CLI.

Una coppia finestra/conteggio protetta da mutex conserva la transizione
atomica. La finestra cambia soltanto quando il tempo avanza; un arretramento
non azzera il conteggio. Un rifiuto nella stessa finestra non incrementa; il
primo tentativo di una nuova finestra imposta il conteggio a uno anche con
limite non positivo. L'oracolo esegue il vero `RateLimiter` con clock controllato
e otto thread: i sedici risultati sono confrontati dai test Rust.

Il filtro agisce su POST invoke/enqueue prima di lookup e parsing JSON. Un
corpo dichiarato oltre il limite produce 413 prima dell'ammissione. Il corpo di
una richiesta rifiutata viene consumato senza accumularlo: oltre il limite
produce 413, altrimenti 429 vuoto con `Retry-After: 1`. Registrazione, callback,
management e retry interni non consumano questa quota.

La prima consegna escludeva erroneamente i nomi catturati vuoti. Codex ha
riprodotto il difetto con test HTTP e con il vero matcher Spring 7.1: il
segmento misto `{name}:invoke` permette una cattura vuota. La stessa prova ha
mostrato la rimozione dei parametri letterali `;…` prima della decodifica.
DeepSeek ha corretto il filtro; il router Axum ora riceve il percorso
normalizzato per segmento, conserva `%3B` e lascia intatta la query. Il test
indipendente prima falliva con 404 invece di 429 e ora passa.

## Verifiche indipendenti

- Workspace: **445 passati, zero fallimenti, due ignorati**; i due test CLI
  ignorati nella suite ordinaria sono stati eseguiti separatamente e passano.
- Fmt e clippy su tutti i target: passati.
- TLS: certificato attendibile accettato, non attendibile e hostname errato
  rifiutati nei tre casi previsti.
- SDK Rust: tre casi passati. SDK Python: tre casi con callback, retry e replay
  idempotente passati; il replay non produce un altro dispatch.
- Build-metadata/OpenAPI: quattro test passati con la feature abilitata.
- Inventario: 40 contratti, 15 scenari M2 e 72 chiavi storiche verificati.
- Tutti i 262 hash dei file SDK sono invariati; nessuna fixture Java originale
  è stata riscritta per adattarla al port.

Log locali: `.local/m2-task5b3c1-*-independent.txt`; RED/GREEN dei percorsi:
`.local/m2-task5b3c1-path-review-{red,green}.txt`. Prove riproducibili e hash sono
in `tools/java-oracles/`; sono prove di classe/matcher, non l'esecuzione
end-to-end del server Java. Tutte le prove applicative sono locali, senza VM.

## Limiti residui

Questo incremento non completa M2 né certifica un footprint finale. Restano
configurazione dei default, policy del client HTTP, riferimenti all'input e
budget aggregati. Il filtro riconosce i nomi vuoti prima dell'ammissione;
la successiva validazione `@NotBlank` del controller Java resta un punto da
allineare: con quota disponibile Rust arriva ancora al lookup e restituisce
404. La prova del matcher non dimostra equivalenza di quella validazione.
