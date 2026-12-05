# Osservazione Docker per il piano one-shot

Il provider Docker legge la salute del runtime one-shot e controlla che
`/runtime/status` appartenga ancora allo slot installato. Una replica
occupata può continuare a contribuire alla capacità. Una replica in
drenaggio, non sana o con un’incarnazione diversa non contribuisce.
La lettura usa la scadenza di readiness del provider e non modifica
l’ammissione delle invocazioni.

Il provider fotografa gli slot sotto lock, rilascia il lock prima dei
probe e verifica di nuovo l’identità degli slot prima di restituire il
conteggio. La facade rifiuta il risultato se nel frattempo è stato
sostituito il provider della funzione. Il control plane verifica la
generazione e il conteggio desiderato prima e dopo la lettura
one-shot e rifiuta letture durante aggiornamenti pendenti. Il percorso `GET /v1/functions/{name}/replicas` riutilizza
questa osservazione. L’osservazione degli altri provider resta quella
esistente.

```sh
cargo test --locked --no-default-features --features container-deployment-provider \
  -p nanofaas-control-plane --lib docker_engine_tests
```

Le prove usano un Engine simulato su socket Unix e un runtime HTTP su
loopback. Un runtime sano e occupato dà capacità locale al piano. Una
risposta di salute negativa o un’incarnazione diversa lasciano la
richiesta prevista al cloud. Una seconda prova ritarda il probe,
cancella e registra di nuovo la funzione, quindi verifica che la
risposta della vecchia generazione venga scartata. Restano da collegare
il ridimensionamento e il blocco temporaneo dell’ammissione per epoca,
il trasporto P2P e il dispatch del piano.
