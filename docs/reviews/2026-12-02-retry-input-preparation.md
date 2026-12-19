# D18 — Fallimento della preparazione dell’input di un retry

Data: 2026-12-02. **Decisione approvata dall’utente:** concludere con l’errore dell’ultimo tentativo se la preparazione dell’input del retry fallisce. Approvazione «ok» dopo la spiegazione di D18. Implementazione e regressioni accettate con la coda asincrona (`ce33c35`); vedere l’aggiornamento in fondo.

La preparazione del retry Java può fallire dopo aver già portato il record allo stato `QUEUED` e al tentativo successivo: `AttemptCompletion.prepareRetry` chiama `resetForRetry` prima di `prepareForQueue`, che può esaurire i riferimenti all’input. Il recupero di `publishRetry` non copre questa eccezione precedente alla pubblicazione.

Due riproduzioni locali con `maxRetries=1`:

- Limite riferimenti 1: il primo accesso fisico fallisce; anche la preparazione del retry fallisce.
- Limite riferimenti 2: un risultato di errore arriva mentre il vecchio input fisico è ancora posseduto; manca il riferimento per preparare il retry.

In entrambi i casi osservati: eccezione `canonical input reader limit reached`, stato `QUEUED`, tentativo 2, future incompleto, zero retry accodati, nessuna chiamata a settlement. Le prenotazioni restano occupate fino alla pulizia esplicita della prova. Non si afferma una perdita permanente nel servizio completo: l’expiry amministrativa potrebbe intervenire.

## Decisione

Se non è possibile preparare l’input del retry, concludere con l’errore dell’ultimo tentativo, come per un rifiuto della pubblicazione in coda. Non lasciare uno stato accodato privo di lavoro. Rilasciare i proprietari logici e quelli eventualmente acquisiti dalla preparazione; mantenere gli input e i posti dei trasporti ancora aperti fino al loro effettivo termine.

Nessun nuovo limite, nessun cambiamento SDK, nessuna riapertura di D15. Il normale percorso di retry resta invariato. Il percorso diretto Rust esistente non deve essere modificato per riprodurre questo difetto Java.

## Evidenza e limiti

[Issue Java #293](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/293), aperta su richiesta dell’utente. Baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`; verificata la stessa sequenza non protetta nel sorgente main `AttemptCompletion.java`, blob `8c35354f8097e5bd9ca9c9db26d6886889174cf0`.

DeepSeek ha eseguito una prova locale con 35 sorgenti originali e cinque stand-in espliciti: due interfacce di logging, FunctionSpec, InvocationRequest e l’API di completamento dello store. Codex ha estratto nuovamente i sorgenti dalla baseline, controllato gli hash e ricompilato/eseguito il driver in una directory distinta, riproducendo i due fallimenti. Lo store sostitutivo usa il settlement reale del record ma non implementa cache Caffeine ed expiry. Non sono stati eseguiti server Spring HTTP, callback runtime reali o integrazione AttemptCoordinator/AttemptTransport.

Artefatti locali: `.local/java-probes/m3-queued-input-2026-12-02/` e `.local/java-probes/queued-input-root-9scn0mah/`; risultato indipendente SHA-256 `2639611fdc6b55f7f01cceff15477e3602cb3df41f5e7689cc053d35e8f07e0b`. I valori di quota osservati non sono una misura del numero di reader né della memoria RSS.

Prima dell’accettazione Rust servono regressioni deterministiche per i due casi, l’errore precedente conservato, nessun ticket fantasma, rilascio dopo drain fisico e assenza di regressioni per retry normali. Questi test Rust non sono ancora implementati.


## Caso aggiuntivo per la coda asincrona

Codex ha eseguito una seconda prova sui medesimi 35 sorgenti originali e cinque stand-in, con driver modificato. Con cap 3 e quattro retry ammessi, la prima chiamata asincrona apre il reader fisico e rilascia quello di coda. Una callback di errore senza numero di tentativo prepara il retry 2. Una seconda callback, mentre quel task e il trasporto iniziale sono ancora trattenuti, esaurisce i riferimenti: record al tentativo 3, solo il vecchio task 2 nel sink, future incompleto. Il primo retry ha invece spazio per il terzo riferimento.

Dopo la pulizia esplicita del task e il settlement manuale, la prenotazione dell’input resta occupata fino alla chiusura del reader fisico. Solo allora le quote tornano a zero. Engine, controller HTTP e cache reali non sono eseguiti. Il mantenimento del ticket precedente nel percorso engine è tracciato in EngineInvocationEnqueuer, non provato end-to-end.

Artefatti locali: .local/java-probes/queued-callback-replacement-root/. SHA-256 del risultato: fe944c48bde6d80e21fb09577f0a715020a9ad4175294beed5496f7f7e77b406. Questo caso guida la regressione HTTP Rust indipendente, non ancora eseguita sulla nuova implementazione.

## Aggiornamento di accettazione — 2026-12-03

Le indicazioni «non ancora implementati/eseguita» sopra descrivono lo stato della
proposta iniziale. Il percorso Rust accettato con `ce33c35` conclude il fallimento
di preparazione con l’errore precedente, rimuove i ticket pendenti e conserva
l’ownership del trasporto fino al drain. La regressione locale con due callback
e limite reader 3 è inclusa in `scripts/check_async_queue_local.py`, eseguita
anche sull’artefatto release. Il percorso diretto resta quello esistente, come
richiesto dalla decisione: non introduce un reader di coda aggiuntivo.

L’incremento dei contatori aggiunge una prova che in questo caso registra un solo
retry preparato, due enqueue e un dispatch fisico. La sua accettazione finale è
tracciata separatamente nella [revisione dei contatori](2026-12-03-application-counter-root-review.md).
