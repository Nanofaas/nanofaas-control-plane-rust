# Decisione — validazione dei default delle funzioni

Stato: approvata dall’utente il 2026-12-02; implementazione accettata dopo revisione indipendente e prove locali.
Riferimento Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

Il record Java `FunctionDefaults` non valida i quattro numeri configurati.
Un probe con il vero Spring Boot Binder e quel record accetta zero e valori
negativi; la stringa vuota e i valori oltre `Integer.MAX_VALUE` sono rifiutati.
Il resolver inserisce questi default quando una richiesta omette i campi,
senza ripetere la validazione Jakarta. Le richieste esplicite, invece, hanno
vincoli `@Min(1)` per timeout/concurrency/queueSize e `@Min(0)` per maxRetries.
Questa analisi combina un probe reale del binding e lettura dei sorgenti;
non è una prova end-to-end del server Java.

Decisione Rust: applicare ai default gli stessi vincoli delle richieste API e
rifiutare all'avvio i default invalidi con un errore che nomina la proprietà:

| Proprietà | Vincolo approvato |
|---|---|
| `nanofaas.defaults.timeout-ms` | almeno 1 |
| `nanofaas.defaults.concurrency` | almeno 1 |
| `nanofaas.defaults.queue-size` | almeno 1 |
| `nanofaas.defaults.max-retries` | almeno 0 |

Non si cambia alcun default valido, né gli SDK. I campi espliciti della funzione
continuano a prevalere. Il confronto del budget timeout/retry con max-lifetime
resta per funzione, dopo la risoluzione, perché una richiesta può sostituire i
default. Il rate limiter è separato: zero/negativo deve restare valido e
rifiutare le invocazioni come in Java.

Lo scostamento è il momento del rifiuto: una configurazione Java permissiva
con valori invalidi per una funzione non avvierebbe il server Rust. L'alternativa
è conservare il binding permissivo e riprodurre le conseguenze runtime.
Il [probe versionato](../../tools/java-oracles/FunctionDefaultsProbe.java) e i
[suoi hash](../../tools/java-oracles/function-defaults-provenance.json) documentano
i 28 casi riprodotti indipendentemente. La [consegna](../testing/function-defaults-progress.md)
include 12 prove di processo e 545 test workspace passati, con SDK invariati.
