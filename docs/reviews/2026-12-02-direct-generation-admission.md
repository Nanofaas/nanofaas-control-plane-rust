# D17 — Primo dispatch e cancellazione concorrente della funzione

Data: 2026-12-02. **Proposta, decisione utente in attesa; non implementata.**
La correzione indipendente delle validazioni NotBlank prosegue nel frattempo.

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

## Proposta raccomandata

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

## Verifica richiesta prima dell’accettazione dell’implementazione

Se viene approvata la proposta: test deterministici di DELETE fra lettura e acquisizione,
DELETE/ricreazione, posto già acquisito che continua a drenare, claim/input rilasciati sul
rifiuto, vecchi retry conclusi con l’errore precedente. Provare sia catalogo persistente sia
modalità volatile, senza nuovo contatore o autorità di capacità parallela. Queste prove
non sono ancora state eseguite.
