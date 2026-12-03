# Revisione del client Kubernetes candidato

Codex ha verificato indipendentemente la prova realizzata da DeepSeek con
effort `xhigh`: **12 controlli passati** sia nella consegna locale sia nella
versione riproducibile nel repository. Gli hash dei sorgenti sono rimasti
identici durante ciascuna esecuzione. [Prova e istruzioni](../../tools/client-probes/kubernetes/README.md),
[risultati e provenienza](../testing/m4-kubernetes-client-probe.json).

## Esito e decisione tecnica

Il candidato è `kube 5.2.0`, senza feature predefinite, con
`client,rustls-tls,aws-lc-rs` e il watcher di `kube-runtime 5.2.0`;
`k8s-openapi 0.29.0` usa i tipi `v1_33`. I metadati ufficiali confermano
che kube 5.2.0 non è ritirato e richiede Rust 1.95, compatibile con la
toolchain locale 1.100.1. La selezione evita `ring` e riusa il provider TLS
già scelto per il core. [Feature ufficiali](https://kube.rs/features/),
[metadati della versione](https://crates.io/api/v1/crates/kube/5.2.0).

La prova giustifica proseguire con il client standard e il suo watcher,
consumando gli eventi senza aggiungere uno Store/reflector di oggetti
completi. Il watcher gestisce paginazione e recupero dopo 410. Il provider
dovrà mantenere solo lo stato necessario a ricavare gli endpoint pronti,
con proprietà e cancellazione esplicite dei task.

**Il rinnovo del token richiede un adattamento.** Il client non modificato
presenta ancora token1 dopo la rotazione e restituisce 401 senza rileggere
il file. Il piccolo helper GET della prova ricrea il client una sola volta
dopo 401: la sequenza osservata diventa token1 riuscito, token1 rifiutato,
token2 riuscito. Rifiuti persistenti, 403 ed errori di trasporto verificano
il confine del retry sullo stesso helper. Questo non è ancora l'adattamento
di produzione: restano da gestire il client condiviso, rinnovi concorrenti,
le altre operazioni e la politica complessiva dei tentativi.

Il riferimento Java è [quello aggiornato per M4](2026-12-03-provider-source-update.md).
Le sequenze PATCH e GET/PUT scale sono confrontate con il sorgente Fabric8
8.0.0, non con una nuova esecuzione dell'applicazione Java. La CA non
attendibile fallisce prima di qualsiasi richiesta HTTP.

## Correzioni richieste dalla revisione

La prima analisi DeepSeek proponeva erroneamente di preferire il service
account quando esiste il file del token. Il sorgente Fabric8 usa prima i
file kubeconfig; il test Java citato disabilita esplicitamente kubeconfig.
La proposta è stata ritirata. La prova usa configurazione esplicita e non
dimostra la parità completa della scoperta delle credenziali.

Il primo test di cancellazione passava anche sostituendo `drop(stream)`
con `std::mem::forget(stream)`: Codex lo ha riprodotto in una copia isolata.
La connessione veniva osservata dopo l'uscita del processo. La versione
corretta osserva EOF mentre il figlio resta vivo in attesa di un riscontro
del test; il controllo negativo con watch trattenuto rileva l'assenza di
rilascio. Il test verifica anche selector, pagine, resourceVersion, eventi
Apply/Delete e relist dopo 410.

Codex ha inoltre reso portabile il runner, eliminato i percorsi della
macchina e il fallback Java, reso atomica la pubblicazione del segnale di
drop e usato scadenze monotone. La versione pubblicata è stata ricompilata
e rieseguita dopo queste modifiche; formato Rust e sintassi Python verificati.

## Limiti dell'accettazione

È accettata la prova del client, **non il provider M4**. Il workspace di
test è separato; manifest e lockfile di produzione non cambiano. Il grafo
delle dipendenze normali del core continua a escludere Kubernetes e i 262
file SDK risultano invariati.

Non sono verificati cluster reali, admission/RBAC, HPA, immagini,
rollout/readiness, rotazione reale del service account o resync dell'informer
Java. Non è stato misurato il footprint del futuro provider; la dimensione
dei binari debug della prova non è una misura del prodotto. I tipi `v1_33`
non certificano il supporto di tutte le funzioni su server Kubernetes 1.33.
