# Porting dei test Java in Rust

Il successo richiede un riscontro per ogni caso Java applicabile. Per
ciascuno registrare l'obiettivo, la copertura Rust verificata o il nuovo
test, e il motivo quando il comportamento appartiene a un altro perimetro.
L'inventario iniziale è in [docs/testing/java-test-port](../../testing/java-test-port/README.md).

## Riferimenti e criterio

L'inventario usa lo stato corrente verificato di NanoFaaS Java
`723b29faa5a41e9880553944f253352cd9172441` e parte dal port Rust
`17012547b6a7dd24c39c1cd55617906ec4555a7f`. La baseline originale
`283e01a` resta il riferimento per le decisioni già prese sul prodotto.
Le variazioni nei test Java successivi alla baseline vanno esaminate
come delta, con il relativo comportamento operativo.

Per assegnare equivalenza, confrontare precondizioni, confine esercitato
e asserzioni osservabili, inclusi status, ordinamento, idempotenza,
rilascio, stato persistito e assenza di effetti collaterali dove rilevanti.
Un test più ampio può coprire più casi, con una prova esplicita per ognuno.
Una corrispondenza parziale indica l'asserzione residua da portare.
Per test parametrizzati o dinamici, esaminare anche i casi e i dati.
I test che materializzano una deviazione già approvata puntano alla
decisione e alla regressione Rust equivalente per l'intento.

## Tranche

| Tranche | Obiettivi e prova locale |
| --- | --- |
| CLI e tipi condivisi | Parsing, output, compatibilità wire e richieste senza mutazioni inattese. Suite `nanofaas-cli` e `nanofaas-protocol`; server finto su loopback ove utile. |
| Core ed execution runtime | API, completamento, retry, ammissione, tempo, idempotenza, catalogo, metriche e ownership. Test core e unità con clock controllato o barriera. |
| Moduli di scheduling e configurazione | Async/sync queue, concorrenza, autoscaling, forecasting e runtime-config. Verifiche con le singole feature e per le composizioni che cambiano la semantica. |
| Provider | Lifecycle, restart, cancellazione e compatibilità pubblica. Riutilizzare API simulate e harness locali. Registrare separatamente i casi che richiedono un daemon reale. |
| P2P, offload e one-shot | Identità, concorrenza, routing, completamento e rilascio fisico. Usare le prove locali già disponibili e mantenere il rinvio di NanoLab. |
| SDK, funzioni, servizi e tooling Java | Collegare le prove originali e i contratti cross-runtime applicabili. Motivare caso per caso test Java-specifici, runner esterni e fixture di supporto. |

## Ciclo di accettazione

1. Affidare a DeepSeek via Claude Code Spark con `--effort xhigh`
   incarichi limitati a un gruppo di comportamenti e alle relative
   superfici di test. Codex mantiene la matrice, verifica le asserzioni
   e decide dove collocare i test mancanti.
2. Riutilizzare fixture, corpus, test pubblici e toolchain esistenti.
   Aggiungere solo copertura mancante. Per una divergenza, produrre un
   caso minimo e registrare la decisione di compatibilità prima di
   incorporare un cambiamento materiale. Separare le correzioni di
   prodotto dai test ove possibile.
3. Verificare in locale con Cargo bloccato e offline. Ispezionare il diff,
   le feature necessarie e le proprietà di ownership e lifecycle. Per
   le regressioni nuove verificare che un'asserzione individui il caso
   difettoso. I test su API simulate e sui daemon locali restano distinti.
4. Chiudere la tranche solo con riferimenti Rust a tutti gli obiettivi
   portabili, esclusioni motivate e comandi di verifica riportati. Chiudere
   il lavoro solo dopo il conteggio finale e una riconciliazione con
   l'inventario iniziale.
