# D25 approvata — notificare anche il servizio precedente

Stato: approvata dall’utente il 2026-12-04. Correzione accettata nella composizione privata del provider: [revisione](2026-12-04-kubernetes-private-provider.md),977 test core passati/1 ignorato. Integrazione pubblica ancora aperta.

La [prova originale](../../tools/java-oracles/k8s-endpointslice-label-change/README.md) compila EndpointSliceWatcher invariato e cattura il suo vero handler con un fixture del DSL/store. Se una slice passa dal servizio A a B, il callback notifica solo B. La vista corrente di A è vuota, ma una cache aggiornata dai callback conserva gli indirizzi precedenti. Il resync simulato continua a notificare solo B. Il provider Java aggiorna solo il pool del servizio notificato: l’impatto sul pool segue dal sorgente, non da un’esecuzione completa del provider.

Decisione Rust: quando cambia l’etichetta del servizio, aggiornare lo stato compatto e notificare prima il servizio precedente, poi quello nuovo; se il servizio non cambia, una sola notifica. Nessun nuovo store o dipendenza, SDK invariati. La decisione esplicita autorizza la correzione di un comportamento difettoso del riferimento Java e può rimuovere backend che oggi restano nel vecchio pool.

Prova ripetuta localmente:1 sorgente originale,0 sostituzioni di classi di produzione; il client/DSL/store sono fixture dichiarati. SHA256 a10b2cd8a7367897e8433cdbe601972e08b6247b10cfe1930a247bb1067986b1. Nessun cluster reale o test di admission Kubernetes; nessuna modifica al repository Java.

Segnalazione Java: [issue #300](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/300), aperta dopo la riproduzione. Il connettore GitHub non consentiva la creazione (403); è stato usato gh nell’autorizzazione dell’utente a segnalare i difetti Java.
