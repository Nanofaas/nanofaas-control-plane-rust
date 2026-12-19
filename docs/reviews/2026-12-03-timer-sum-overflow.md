# D20 — Somme dei timer senza overflow con cambio di segno

Data: 2026-12-03. **Approvata dall’utente il 2026-12-03:** usare la somma a 128 bit.
L’implementazione dei timer resta da completare e verificare; l’approvazione
non costituisce accettazione del codice.

## Problema riprodotto

Con il filtro SOAK originale e Micrometer 1.18.0 / Prometheus reali, registrare
`Long.MAX_VALUE` millisecondi e poi 1 millisecondo nello stesso timer init produce:

| Stato | Count | Somma esportata in secondi |
|---|---:|---:|
| Primo campione | 1 | 9.223372036854776E9 |
| Dopo il secondo campione | 2 | -9.223372036853775E9 |

Lo scrape continua a riuscire: è la metrica a diventare negativa. La conversione
di un singolo campione satura ai nanosecondi massimi signed 64-bit, ma la somma
`LongAdder` successiva va in overflow. `ExternalDispatcher.parseInitDuration`
accetta il valore come Long; `ExecutionCompletionHandler` inoltra il valore al
timer se cold-start e non nullo. BASIC filtra il timer init: questo caso riguarda
ADVANCED/SOAK.

La prova esegue un timer reale e il filtro originale, non un server Spring o un
intero dispatch HTTP. Il percorso applicativo è verificato sul sorgente della
baseline e sul main corrente. Le classi sono state ricompilate in una directory
nuova e i risultati sono byte-identici. [Driver e replay](../../tools/java-oracles/timer-distribution-semantics/README.md).

Issue aperta su richiesta dell’utente: [Java #295](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/295).

## Decisione Rust approvata

Usare `sum_nanos: u128` per accumulare i campioni senza il cambio di segno della
somma Java. Conservare la conversione del singolo campione Java: valori negativi
ignorati, zero contato, conversione millisecondi/nanosecondi saturata al limite
signed 64-bit. Esportare poi la somma in secondi come numero floating-point.
Il caso sopra produrrebbe count 2 e somma positiva circa 9.223372036855776E9.

Il campo somma occupa 16 byte anziché 8, prima dell’allineamento della struttura.
Il costo è fisso per timer; nessuno storico dei campioni, nessuna dipendenza o
mappa aggiuntiva. Layout e RSS effettivi saranno misurati sull’implementazione,
non dedotti da questa differenza di campo.

Nessun cambiamento a SDK, input/header accettati, risposte delle invocazioni,
profili o limiti delle chiamate. Per somme rappresentabili dal signed 64-bit il
risultato conserva l’accumulo intero prima della conversione finale; cambia solo
il comportamento oltre il limite che Java fa diventare negativo.

Alternativa: riprodurre l’overflow signed 64-bit di Java anche nelle metriche
Rust. È semplice, ma conserva una somma cumulativa negativa per durate positive.

Questa decisione richiede conferma perché cambia un valore osservabile rispetto
alla versione Java; il [registro decisioni](../ROADMAP.md) prevede di riportare
all’utente i cambi pubblici sostanziali prima dell’implementazione. L’aggiunta del
profilo ADVANCED, invece, fa già parte del porting richiesto e non richiede una
nuova autorizzazione.
