# Riferimento Java per i provider M4

Il 2026-12-03, dopo l'autorizzazione dell'utente, il checkout Java è stato
aggiornato con `git pull --ff-only origin main` da
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205` a
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`.
Codex adotta quest'ultimo commit come riferimento per il lavoro sui provider
M4. È un aggiornamento circoscritto del riferimento sorgente, non una nuova
deroga di compatibilità approvata dall'utente.

Gli oracoli e i contratti già accettati conservano i rispettivi commit e hash.
Non si rigenerano aspettative precedenti contro un `main` variabile. Ogni nuova
prova sui provider deve indicare il commit esatto e le classi originali usate.

## Cambiamenti pertinenti

Il confronto fra i due commit modifica 18 file. La riduzione dei modelli
Fabric8 e degli hint Builder/Fluent riguarda il packaging Java: non richiede
dipendenze equivalenti nel core Rust. Sono invece osservabili:

- la configurazione Kubernetes tramite `Config.autoConfigure(null)`, con
  verifica della CA del service account e rinnovo del token dopo HTTP 401;
- `NANOFAAS_HANDLER_TIMEOUT` derivato dal timeout della funzione, salvo un
  valore esplicito nell'ambiente della funzione;
- l'aggiornamento dell'ambiente dei pod dopo PATCH e l'equivalente riavvio
  delle repliche nei provider locali;
- i permessi RBAC necessari per validazione delle immagini e modifica dei
  Service.

Fonti: [diff Java fissato](https://github.com/Nanofaas/nanofaas-control-plane-java/compare/283e01a81fad40b05ff1f9a0b0586fcbf13e0205...8a681ff4a83badd28f8350f68f227737e8cb5ce8),
`KubernetesClientConfig`, `KubernetesDeploymentBuilder`,
`KubernetesResourceManager` e `LocalManagedDeploymentProvider` a tale revisione.
I test upstream sono stati letti; questa ricognizione non equivale alla loro
esecuzione locale né alla verifica di un cluster reale.

## Vincoli dell'implementazione

Il provider resta opzionale. Le dipendenze `kube`/`k8s-openapi`, se adottate,
possono essere dipendenze opzionali del crate esistente: il controllo
`FORBIDDEN_CORE_PACKAGES` vieta la loro presenza nell'artefatto core, non
impone un nuovo crate. La scelta del client richiede prove di autenticazione,
watch, gestione degli errori e footprint; non è accettata sulla sola analisi.

L'analisi DeepSeek ha individuato una differenza fra il contratto SPI di
rimozione parziale e il percorso Kubernetes di cancellazione sequenziale.
È una questione da riprodurre e valutare nel lifecycle completo, non ancora
un bug dimostrato né una decisione di cambiare comportamento.

HPA, validazione e inventario delle immagini restano nel perimetro del
provider. È possibile sviluppare prima fondazioni interne, mantenendo il
rifiuto esplicito delle capacità non implementate; non si dichiara il modulo
completo con questi percorsi mancanti.

## Verifiche dell'aggiornamento

Gli hash dei due file locali preesistenti sono rimasti identici dopo il pull:
`docs/performance/history.md` e
`docs/performance/releases/v0.24.0.json`. Il checkout conserva solo quelle
modifiche locali. Il controllo SDK successivo rileva 262 file verificati,
zero modificati e zero mancanti. Non sono stati modificati sorgenti Java o CI.

Un nuovo controllo del PATH non trova `docker`, `podman`, `nerdctl`, `ctr` o
`kubectl`. Nessuna VM o infrastruttura è stata creata. Le prove con API
simulate locali dovranno dichiarare separatamente ciò che resta da verificare
su un runtime reale.
