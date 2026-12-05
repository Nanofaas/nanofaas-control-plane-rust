# Pausa dell’ammissione Docker one-shot

Il provider sospende l’ammissione della funzione sotto lo stesso lock
che seleziona e riserva gli slot. Le prenotazioni ancora da inviare
e le esecuzioni fisiche in corso conservano i propri slot. La pausa
non avvia il drenaggio di quei container. Una lettura della capacità
mentre l’ammissione è sospesa restituisce zero repliche pronte.

La riapertura richiede il token corrente e lo stesso insieme di slot.
La modalità ordinaria attende che gli slot siano liberi. La modalità
che conserva gli slot occupati riapre l’ammissione soltanto per gli
slot effettivamente liberi, mantenendo le occupazioni in corso.
Un token scaduto, riutilizzato o appartenente a un altro provider non
riapre la funzione. Un’osservazione partita prima della pausa viene
scartata anche se il provider ha già riaperto quando arriva il
risultato. Nessun lock resta acquisito durante i probe HTTP.

Il riferimento è `ReplicaSlots.beginQuiesce` e `resumeRetained` del
commit Java `8a681ff4a83badd28f8350f68f227737e8cb5ce8`. Rust usa un
token interno opaco, con identità assegnata dall’allocatore esistente
e associazione agli slot del provider. L’operazione è ancora invocata
solo dai test. Il coordinatore delle allocazioni deve collegare
il blocco della coda e il ridimensionamento per epoca.

```sh
cargo test --locked --no-default-features --features container-deployment-provider \
  -p nanofaas-control-plane --lib docker_engine_tests
```

La revisione della bozza DeepSeek ha mantenuto il controllo che distingue
uno slot libero da uno slot in drenaggio. L’implementazione collega
la pausa alle operazioni del provider con un solo stato sotto lock.
Il token osserva l’identità degli slot senza prolungarne la vita;
la riapertura consuma la pausa registrata dal provider.

Le prove usano Engine simulato e un runtime su loopback. Esercitano
il token di un’altra funzione, la riapertura con prenotazione o
invocazione ancora in corso, il ridimensionamento durante una pausa
e la risposta tardiva di un probe effettuato prima della sospensione.
