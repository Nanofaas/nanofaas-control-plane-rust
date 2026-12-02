# D17 — Primo dispatch e cancellazione concorrente della funzione

Data: 2026-12-02. **Decisione: mantenere il comportamento pubblico Java, con verifica dei problemi di risorse.**
L’utente ha scelto «manteniamo il comportamento java se non è problematico».
Non viene introdotto il rifiuto sistematico della vecchia identità al primo dispatch.
NotBlank e allocatore condiviso sono nel frattempo accettati (`73dcfe8`, `f2b9ca6`).

## Caso concreto

1. Un’invocazione legge la configurazione della funzione `echo` e la sua identità interna A.
2. Prima che acquisisca il posto per il primo tentativo HTTP, un DELETE elimina `echo`.
   Eventualmente viene registrata di nuovo con lo stesso nome e identità B.
3. L’invocazione originale tenta di acquisire il posto.

Java usa due operazioni diverse: il primo dispatch diretto acquisisce **per nome**;
i retry acquisiscono **per identità**. Nel primo caso, se la voce di capacità è sparita,
il registro può ricrearne una; se esiste B, può acquisire un posto da B. L’identità
logica dell’esecuzione resta A e non deve essere riscritta per farla coincidere col posto
fisico. Il comportamento non è equivalente a rifiutare sempre una vecchia identità.

## Proposta precedente, non adottata

Anche il primo dispatch Rust acquisisce un posto esclusivamente dall’identità letta per
l’invocazione. Se il DELETE ha già ritirato A, non parte alcun tentativo HTTP e la nuova
invocazione riceve il **429 con corpo vuoto già usato per il mancato accesso alla capacità**.
La prenotazione logica, l’input e l’eventuale claim idempotente vengono rilasciati.
Se il posto era già acquisito prima del DELETE, la chiamata continua a possederlo fino
alla conclusione del trasporto, come adesso. I retry conservano il comportamento esistente:
se non possono partire, concludono con l’errore che li aveva provocati.

Il controllo per identità evita un percorso speciale per il primo tentativo e impedisce
che una richiesta con configurazione A acquisisca capacità da B o ricrei capacità dopo
la cancellazione. **Non introduce un limite globale**, non cambia D15, non modifica gli
SDK e non cambia i limiti delle invocazioni senza questa concorrenza con DELETE.

Alternativa: conservare il primo accesso per nome come Java, mantenendo distinti identità
logica e posto fisico e documentando i casi di cancellazione/ricreazione. È implementabile;
non viene scartata senza decisione. Nessuna delle due opzioni modifica il cambio scheduler
sancito da D16.

## Evidenza e limiti

Baseline Java `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`:

- `execution/AttemptCoordinator.java:99`: il primo dispatch chiama l’overload per nome.
- `controlplane/capacity/FunctionCapacityRegistry.java:238`: inizializzazione se assente,
  acquisizione dalla generazione corrente, configurazione lifecycle non sovrascritta.
- `controlplane/service/ExecutorBackedInvocationEnqueuer.java:144`: retry per generazione.
- `controlplane/execution/ExecutionRecord.java:331` e
  `P07cReviewFixTest.retryKeepsTheLogicalAdmissionsGenerationIdentity`: identità logica stabile.

Una prova locale con nove sorgenti Java invariati, hash ricontrollati contro la baseline,
e due soli stub SLF4J senza effetti ha prodotto queste sei osservazioni:

| Operazione sul registro di capacità | Risultato osservato |
|---|---|
| Due posti configurati, uno occupato, limite abbassato a uno | Retry per identità rifiutato |
| Limite rialzato a due | Retry per identità ammesso |
| Rimozione senza posti occupati, poi acquisizione per nome | Ammessa con identità nuova |
| Rilascio di quel posto | Resta una voce attiva senza chiamate |
| Registrazione sostitutiva con limite uno, acquisizione per nome con vecchio limite due | Usa l’identità sostitutiva e mantiene limite uno |
| Retry con identità originale dopo sostituzione | Rifiutato |

Sorgente e risultato locali: `.local/CapacityAdmissionBoundaryProbe.java` e
`.local/capacity-admission-boundary.tsv`; provenance dei nove sorgenti in
`.local/java-probes/capacity-registry-root/provenance.json`. La prova riguarda il componente
Java reale, **non un server HTTP Java completo**. La sequenza pubblica concorrente è stata
tracciata nei sorgenti, non riprodotta end-to-end. Non viene presentata come incidente o
bug Java confermato; l’inizializzazione per nome è legittima nell’uso standalone.

## Verifica originariamente proposta per il rifiuto (non adottato)

Se viene approvata la proposta: test deterministici di DELETE fra lettura e acquisizione,
DELETE/ricreazione, posto già acquisito che continua a drenare, claim/input rilasciati sul
rifiuto, vecchi retry conclusi con l’errore precedente. Provare sia catalogo persistente sia
modalità volatile, senza nuovo contatore o autorità di capacità parallela. Queste prove
non sono ancora state eseguite.

## Decisione operativa dopo la risposta dell’utente

Il primo tentativo acquisisce per nome e usa il limite della capacità corrente, ignorando
il vecchio limite quando la voce ha un proprietario lifecycle. I retry restano legati
all’identità dell’ammissione logica; tale identità non viene riscritta se il posto fisico
appartiene a una generazione diversa. Nessun limite globale o cambiamento SDK.

La prova locale aggiuntiva `.local/CapacityLateAdmissionProbe.java` contro i nove sorgenti
Java già verificati ha osservato: 2.000 nomi registrati/rimossi, acquisiti per nome e poi
rilasciati lasciano 2.000 voci attive vuote. Inoltre una registrazione che incontra una
voce standalone occupata ne adotta l’identità e il contatore: con limite uno il posto già
occupato impedisce un altro dispatch. Rilasciato il posto, la voce registrata rimane.
Sono osservazioni del registro reale, non una riproduzione completa via HTTP, e non
vengono presentate come bug Java confermato nel percorso pubblico.

Scelta interna di Codex per l’edge: eliminare le voci auto-create, prive di proprietario
lifecycle, quando l’ultimo posto viene restituito. Creazione e prima acquisizione devono
essere atomiche sotto il mutex di capacità, evitando nuovi rifiuti introdotti dalla
pulizia. Se una registrazione adotta la voce mentre è occupata, essa diventa lifecycle-owned
ed è conservata. Identità e contatori della voce adottata non devono essere duplicati.
Questa gestione della cache interna deve preservare gli esiti pubblici per nome e viene
accettata soltanto dopo test di concorrenza, drain e DELETE/ricreazione.

Il piano di integrazione è in
[capacità di produzione](../superpowers/plans/2026-12-02-production-capacity.md).
