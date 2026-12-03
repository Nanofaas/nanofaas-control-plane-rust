# PATCH dell'ambiente Kubernetes — contratto Java verificato

Il ResourceManager Java originale è stato eseguito contro una fixture HTTP locale
in sette scenari; il [probe riproducibile](../../tools/java-oracles/k8s-environment-update/README.md)
è stato poi rieseguito da una nuova estrazione e compilazione.

La prima GET consente il no-op se il Deployment manca o l'ambiente è già uguale.
Altrimenti Java legge di nuovo il Deployment e invia JSON Patch. Il corpo include
`metadata.resourceVersion` della seconda lettura, oltre alle sole differenze
nell'ambiente del primo container. Repliche e sidecar cambiati tra le letture
sono conservati. Errori500 e409 vengono propagati senza ulteriori richieste nella
configurazione di prova con retry disabilitato.

## Decisione per il prossimo incarico Rust

Conservare la doppia lettura, il no-op iniziale e la resourceVersion. Un patch
limitato al campo env è più semplice del diff generico, ma deve includere la
versione e preservare i campi non interessati. Un merge patch con l'intero array
containers rischia invece di sovrascrivere sidecar o modifiche concorrenti.
La sostituzione del solo env tramite JSON Patch verrà verificata contro gli
stessi stati finali; non richiede un motore generico di differenze JSON.

È una scelta implementativa per conservare il comportamento Java, non un nuovo
scostamento da approvare. Nessuna modifica dell'ambiente Rust è ancora implementata.
Il probe mostra il valore di versione trasmesso e la propagazione di un409
iniettato: non esegue il controllo di concorrenza di un apiserver reale.

Il server di prova applica il JsonPatch originale, e controlla che il primo
container abbia l'ambiente atteso mantenendo repliche e sidecar aggiornati.
19 classi originali, un solo sostituto della costante provider; nessuna prova di
pool/catalogo/Spring/rollout. SHA del risultato canonico:
`9b445983c1db375752309bcc7e9cb5c85a8353cd694b2dcdb29e9e4c98b15b53`.
