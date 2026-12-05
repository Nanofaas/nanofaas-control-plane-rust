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

Quando scade la proprietà di un’epoca pubblicata, il successore
riusa lo stesso drenaggio. Il catalogo chiude le ammissioni, attende
che i tentativi in corso siano terminati tramite retry del comando e
verifica che Docker confermi zero repliche. In caso di errore o
scadenza del successore, la proprietà scaduta continua a impedire
ridimensionamenti ordinari. Il limite configurato viene ripristinato
nel rilascio esplicito. Durante un recupero, la riapertura richiede
la pubblicazione della capacità del successore.

I riferimenti Java sono `ManagedDeploymentCoordinator.setReplicasLocked`,
`setReadyConcurrency` e `recoverReplicaLease` al commit
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. La prova Rust esercita
il percorso mediante comandi interni, compilati per i test.
Il recupero è esercitato tramite il comando di preparazione del
successore. Restano da collegare il trasporto e l’orchestrazione
nel binario.

```sh
cargo test --locked --offline -p nanofaas-control-plane --lib docker_one_shot
```

Engine e runtime sono fixture locali. I test annullano l’attesa del
chiamante durante la scrittura del catalogo, forzano un errore
dell’Engine, verificano il retry e provano a pubblicare risultati di
un’epoca precedente o di una funzione eliminata e registrata di nuovo.
Il rilascio attende che le ammissioni in corso siano terminate e
riabilita il ridimensionamento ordinario solo al termine.
La prova `docker_one_shot_recovers_an_expired_published_epoch_after_drain`
usa tempo virtuale e verifica il rifiuto con una chiamata ancora
in corso, la scadenza durante il salvataggio, il retry dopo errore
Docker, il rifiuto del token precedente e una sola notifica di
capacità, emessa dalla pubblicazione del successore.

`docker_one_shot_driver_keeps_routes_until_successor_activation`
negozia due epoche V2 senza peer. Verifica che il solo comando di
attivazione ritiri il router corrente, che i retry READY restino
associati all’epoca attiva e che una richiesta annullata durante il salvataggio
possa riprendere la stessa attivazione. Controlla il ritiro del
predecessore senza fermare le repliche trasferite e il drenaggio
finale in presenza di una prenotazione ancora attiva.
