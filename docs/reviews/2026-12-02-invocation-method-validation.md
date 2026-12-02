# M2 Task 5b4 — validazione dei metodi di invocazione

Accettata dopo verifica indipendente il 2026-12-02. Riferimento
Java `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; SDK e checkout Java non sono
stati modificati. L'incremento non tocca default di funzione, pool, coda,
settings né la proposta di validazione pendente.

## Comportamento

`InvocationController` è `@Validated` e dichiara
`@PathVariable @NotBlank(message = "Function name is required")` su
`invokeSync`/`invokeAsync`, e
`@PathVariable @NotBlank(message = "Execution ID is required")` su
`getExecution`. `GlobalExceptionHandler.handleConstraintViolation` rimuove il
prefisso del metodo dal property path, quindi le risposte Rust sono lo stesso
`400 VALIDATION_ERROR` già usato per l'ID callback:
`Request validation failed` con dettaglio `name: Function name is required`
oppure `executionId: Execution ID is required`.

La semantica è quella del vero `NotBlankValidator` di Hibernate Validator
9.1.6.Final: `String.isBlank`. L’helper Rust riusa `java_is_whitespace`.
U+0085, NBSP/U+00A0, U+2007 e U+202F **non** sono blank; U+001C, U+1680,
U+2003, U+2028 e U+3000 lo sono. La cattura vuota `:invoke`/`:enqueue` e la
forma `%3Ainvoke` raggiungono la validazione; un segmento vuoto di
`GET /v1/executions/` resta un 404 non instradato.

## Ordine derivato dal sorgente

- I filtri esterni mantengono la precedenza: corpo dichiarato o trasmesso
  oltre il limite è 413, il rifiuto rate è 429 vuoto, prima della validazione.
- La selezione media (415) resta prima della validazione del controller.
- Un `@RequestBody byte[]` vuoto è l'errore framework di body mancante e
  conserva il percorso `BAD_REQUEST` esistente; per quel caso le constraint
  non vengono valutate.
- Con body non vuoto, la conversione tipizzata di `X-Timeout-Ms` precede
  method validation e parsing JSON manuale. Un errore di conversione è
  `BAD_REQUEST` `Type mismatch.` e vince su nome blank e JSON malformato.
- Le constraint di metodo precedono `read(body)`: nome blank e/o timeout fuori
  range producono `VALIDATION_ERROR` prima dei controlli su JSON malformato,
  input mancante o input `null`. I dettagli combinati nome+range sono verificati
  come insieme non ordinato, perché il sorgente Java raccoglie un `Set`.
- `invokeAsync` non lega `X-Timeout-Ms`: il valore è ignorato, mentre la
  constraint sul nome precede comunque il parsing manuale.

## Oracolo e prove

L'oracolo eseguito è il vero `NotBlankValidator` con
`jakarta.validation-api` 3.1.1, su 15 casi null/vuoto/Unicode:
`tools/java-oracles/NotBlankProbe.java`, `notblank-results.tsv`,
`notblank-provenance.json`. Il provenance registra gli hash dei sorgenti
`InvocationController`, `GlobalExceptionHandler`, `ApiErrorResponses` e
`NotBlankValidator`, degli artefatti binari e di generatore/output. È
evidenza a livello di validator, non un server Java completo.

Regressioni focali in
`crates/control-plane/tests/invocation_method_validation.rs`: nomi Unicode
validi/non validi per invoke/enqueue, catture vuote, GET status, priorità
rate/oversize dichiarato e chunked, JSON non vuoto malformato con conversione o
range invalidi, input mancante con nome blank, constraint combinate, 404 per
nome non blank mancante, timeout ignorato su enqueue. Passano anche la suite
indipendente `http_method_validation_review.rs` e le suite HTTP esistenti.

Verifiche locali: 6 test focali; `http_headers_review` (5),
`lifecycle_capacity` (20), `local_dispatch` (9), `rate_inputs_review` (2),
`rate_limit` (8); workspace **478 passati, 0 fallimenti, 2 ignorati** (i due
normali test CLI reali); fmt e clippy puliti. Nessuna nuova dipendenza, flag,
codice di stato o modifica a framework/routing.

## Limiti

Il sorgente raccoglie gli argomenti in un `Mono.zip` nell'ordine dei parametri
(body indice 1, timeout indice 4) e poi esegue method validation. Il caso combinato
di body vuoto ed errore di conversione dell’header conserva il percorso Rust
body-first esistente. L’ordine dei parametri non dimostra da solo la precedenza
fra errori asincroni di risoluzione: manca una prova completa del controller
Java per questo caso. Restano
aperti configurazione residua, budget aggregati e profili edge. M2 non è
completa.


## Accettazione indipendente

Codex ha verificato 478 test workspace, 48 controlli HTTP/lifecycle mirati,
CLI reale (2), TLS (3), SDK Rust (3), SDK Python con callback/retry/idempotenza
(3), metadata (4), fmt/clippy e inventario. Zero fallimenti; i due test CLI
normalmente ignorati sono stati eseguiti separatamente. Tutti i 262 hash SDK
sono invariati. I due test di processo indipendenti coprono la matrice Unicode
e gli errori combinati; hash dei sorgenti e dell’oracolo ricontrollati.
