# Preparazione locale dell’epoca one-shot

Il percorso locale usa il record di calibrazione immutabile e le risposte
staccate del registro. Il chiamante fornisce numero di generazione e
capacità di controllo fisico già rilevata. Il costruttore dell’input non
acquisisce lock del catalogo, non avvia task e non interroga il provider.
La revisione della configurazione, la revisione e l’hash del profilo,
la generazione e il digest immagine accompagnano il problema locale.
Le funzioni seguono l’ordine UTF-16 di Java, che incide sui pareggi di LSP.

La finestra di forecasting copia il modello selezionato al momento della
preparazione. Le query Oracle devono avere copertura completa per ogni
funzione e consegnare la stessa revisione. Il percorso usa i segmenti
originali con durate esatte e conserva i carichi già sulla griglia, come
richiesto dalla correzione Java #323. I modelli nativi mantengono il valore
zero in assenza di una previsione utilizzabile.

```sh
cargo test --locked --offline --no-default-features --features forecasting,runtime-config -p nanofaas-control-plane --lib offload_epoch_input
cargo test --locked --offline --no-default-features --features forecasting,runtime-config -p nanofaas-control-plane --lib forecasting::tests
cargo test --locked --offline --no-default-features --features forecasting,runtime-config,forecasting-wasm -p nanofaas-control-plane --test forecasting_profile
cargo test --locked --offline --no-default-features --features forecasting,runtime-config,forecasting-wasm -p nanofaas-control-plane --test runtime_config forecasting_patches_use_the_shared_revision
sh scripts/check_architecture.sh
```

La prova usa uno snapshot di un record realmente inserito nel registro
Rust. Il backend è rappresentato dalla capacità dichiarata nella prova.
Sono verificati il passaggio fino al solver, il rifiuto di una generazione
incompatibile, di una capacità assente, di un nodo privo di copertura Oracle
e di revisioni Oracle miste. La modifica a caldo del modello si applica
alle nuove finestre. Il costruttore è compilato solo nei test con
`forecasting`. Il control plane non espone ancora la preparazione one-shot.
