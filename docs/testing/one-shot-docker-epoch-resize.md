# Ridimensionamento Docker one-shot per epoca

Il cambio di capacità viene accettato come operazione posseduta dal
coordinatore del catalogo. Condivide coda e serializzazione con PATCH,
DELETE e ridimensionamento ordinario. La cancellazione del chiamante
non interrompe l’operazione già accettata.

Il percorso controlla generazione, epoca, provider e profilo della
funzione, quindi blocca sia la coda sia l’ammissione fisica. Riusa la
scrittura durevole già impiegata dal ridimensionamento ordinario.
Se Docker fallisce, il conteggio desiderato resta disponibile per
il retry e la coda resta bloccata. Dopo il cambio di repliche, il
provider può riaprire gli slot fisici conservati e osservarne la
capacità. La coda resta sospesa fino al comando di pubblicazione.
Solo il risultato aggiornato per la stessa generazione può
pubblicare il limite osservato e riaprire la coda. Zero repliche
mantengono la coda sospesa. Per rilasciare il controllo dell’epoca,
il chiamante sospende di nuovo l’ammissione e torna dopo il drenaggio.
Il coordinatore scala a zero, ripristina il limite configurato e
restituisce il controllo al ridimensionamento ordinario. Un’epoca
rilasciata non può riappropriarsi delle repliche con un retry tardivo.

Il riferimento Java è `ManagedDeploymentCoordinator.setReplicasLocked`
e `setReadyConcurrency` al commit
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. La prova Rust esercita
il percorso mediante comandi interni, compilati per i test.
Restano da collegare la scadenza delle lease, il ciclo di attuazione,
la pubblicazione del piano e il trasporto.

```sh
cargo test --locked --no-default-features --features container-deployment-provider \
  -p nanofaas-control-plane --lib docker_engine_tests
```

Engine e runtime sono fixture locali. I test annullano l’attesa del
chiamante durante la scrittura del catalogo, forzano un errore
dell’Engine, verificano il retry e provano a pubblicare risultati di
un’epoca precedente o di una funzione eliminata e registrata di nuovo.
Il rilascio attende che le ammissioni in corso siano terminate e
riabilita il ridimensionamento ordinario solo al termine.
