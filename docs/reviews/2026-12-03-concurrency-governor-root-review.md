# Concurrency-control — revisione indipendente

Data: 2026-12-03. **Implementazione accettata**, con misura release separata.
Riferimento Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
[Prove esatte](../testing/m3-concurrency-governor-verification.json).

Il modulo opzionale comprende FIXED, STATIC_PER_POD, ADAPTIVE_PER_POD, BUDGETED
e SOJOURN. Usa i timer service/e2e effettivi e l'autorità di capacità esistente.
Richiede almeno una coda; non abilita moduli implicitamente e non introduce
nuove dipendenze. Il core resta senza moduli opzionali per default.

## Decisioni e ownership

D21 interpreta la modalità omessa/null come FIXED. D22 limita il minimo
BUDGETED/SOJOURN alla concorrenza configurata prima del massimo opzionale.
Configurazione salvata, accettazione API e SDK restano invariati. I minimi
aggregati possono superare il budget condiviso, come in Java: non è il limite
globale ai dispatch fisici escluso con D15.

Un solo task seriale esegue cicli a frequenza fissa, iniziando dopo un intervallo
completo. Il catalogo fornisce uno snapshot compatto; i calcoli non copiano
comandi, variabili d'ambiente o istogrammi. La generazione di capacità possiede
stato e ultima decisione. Il cambio di modalità conserva gli stati inattivi;
la rimozione li libera anche se vecchi trasporti devono ancora drenare.
Calcoli e applicazione verificano l'identità della generazione. Un PATCH del
limite resta vincolante al momento dell'applicazione; diminuire il limite non
cancella le chiamate già in corso.

Le metriche target e modalità sono registrate alla prima decisione, con cinque
etichette one-hot, ed escluse da BASIC. EXTERNAL/LOCAL usano una replica;
i record gestiti indisponibili non ricevono osservazioni inventate.

## Rilievi risolti

- La prima implementazione usava il parametro globale per inizializzare
  ADAPTIVE. Java inizializza invece a 2 (o al target della funzione), applicando
  i vincoli del controller; il parametro globale è solo un fallback successivo.
  Correzione richiesta a DeepSeek e verificata anche tramite HTTP con valore 7.
- `AppState::join_shutdown` rimuoveva il proprietario prima di attenderne la
  chiusura. Ora mantiene un `Arc`; il task resta nel mutex durante l'attesa.
  Una prova a singolo poll interrompe il chiamante e verifica la seconda chiusura.
  Un controllo separato impedisce l'avvio tardivo dopo shutdown.
- L'intervallo in millisecondi viene saturato a `Long.MAX_VALUE` nanosecondi,
  come `TimeUnit.MILLISECONDS`, prima di creare il timer Tokio. Cinque valori
  di confine sono stati verificati con il JDK locale; test deterministico e
  prova di avvio con `Long.MAX_VALUE` superati.
- Il test SOJOURN iniziale inviava lavoro prima della prima decisione, senza
  assicurare pressione reale. Ora attende il limite iniziale e trattiene i
  trasporti con un segnale esplicito. Un wrapper locale che leggeva stdout e
  stderr in sequenza aveva inoltre bloccato l'output dell'errore: corretto
  unendo i flussi. Non era una prova di deadlock nel server.
- La revisione finale ha rimosso una copia inutilizzata del tetto nello snapshot
  metrico e confinato ai test quattro adattatori per le fixture numeriche.
  Due regressioni indipendenti coprono generazioni ritirate ancora trattenute
  dai trasporti e un grant calcolato prima di un PATCH del tetto.

## Verifica indipendente

| Composizione | Test passati | Ignorati |
|---|---:|---:|
| Core/workspace | 865 | 3 |
| async-queue | 822 | 1 |
| sync-queue | 801 | 1 |
| Entrambe le code | 849 | 1 |
| async-queue + controller | 837 | 1 |
| sync-queue + controller | 815 | 1 |
| Entrambe + controller | 864 | 1 |

Le righe sono esecuzioni distinte, non test tutti diversi. Superati inoltre
quattro controlli metadata/OpenAPI, Clippy su tutti i target delle sette
composizioni e della variante metadata, fmt e il rifiuto della composizione
controller senza code.

Il checker indipendente esegue 15 scenari per ciascuna composizione con
controller: **45 prove HTTP**, più **68 regressioni dei timer**, controlli
precedenti delle code (11/7/10/10), HTTPS e tre casi per ciascuno degli SDK
Rust/Python. Verificati 40 contratti, 15 scenari M2 e 72 chiavi inventariate;
262 file SDK invariati. Hash del manifest sorgenti prima/dopo identico:
`25d884b24c0da585dfee595a73a8fa7d8e2adb4d341c445e3cbe8a1d82080a25`.

Le 83 osservazioni SLO/SOJOURN/proprietà sono state riprodotte due volte dal
revisore con sorgenti Java originali. Sono prove di componenti, non un avvio
completo Spring o Kubernetes. Il [bundle](../../tools/java-oracles/slo-sojourn/README.md)
dichiara esplicitamente collaboratori simulati e dipendenze.

## Limiti e seguito

M3 non è chiusa: autoscaler e provider gestiti restano da integrare. Il budget
predefinito usa i processori visibili alla libreria standard Rust; non si
asserisce equivalenza di discovery su ogni combinazione JVM/container.
Dimensioni release e memoria sono riportate nel checkpoint separato, non dedotte
dai binari di sviluppo.

Dopo la matrice, l'utente ha autorizzato il pull Java: checkout avanzato a
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. I due file locali di performance sono
rimasti identici e i 262 file SDK sono stati ricontrollati. La baseline delle
prove qui sopra rimane fissata; le novità provider vengono valutate per M4.
