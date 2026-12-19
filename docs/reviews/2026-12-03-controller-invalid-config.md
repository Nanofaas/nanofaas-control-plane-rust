# D21–D22 — Configurazioni problematiche dei controller

Data: 2026-12-03. **D21 e D22 approvate dall’utente il 2026-12-03.**
D21: modalità omessa/null interpretata come FIXED. D22: minimo limitato al
tetto della funzione prima di applicare il massimo. Le correzioni runtime
restano da implementare e verificare; gli algoritmi privati già assegnati a
DeepSeek mantengono il proprio perimetro e non ne dichiarano l’integrazione.

## Prove e issue Java

L’oracolo esegue il resolver, il governor e i controller originali: 43 classi
immutate, dieci JAR, quattro stand-in (logging e annotazione Jackson), quattro
collaboratori espliciti nel driver. Tredici scenari sono stati rieseguiti da
Codex in una directory nuova, con output identico byte per byte; anche il runner
pubblicato è stato rieseguito separatamente. SHA-256 dei risultati:
`5366969997e6564936f20d5b2126a50885044265ce0764cb44fc8c92fb72ef59`.

Sono prove di componenti: non eseguono HTTP, Spring, Bean Validation, PATCH,
scheduler periodico o provider. Per DEPLOYMENT eseguono la normalizzazione del
resolver ma usano registrazioni non gestite nel driver. I sette sorgenti
rilevanti del main Java corrente coincidono con la baseline verificata.
[Driver, risultati e riproduzione](../../tools/java-oracles/concurrency-control-defects/README.md).

Issue aperte su richiesta dell’utente: [#296](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/296)
e [#297](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/297).

## D21 — Modalità nulla nel governor

Per EXTERNAL/LOCAL il resolver conserva un blocco concurrencyControl con mode
null. Il governor Java passa il valore a uno switch e interrompe il resto del
ciclo. Nella prova, la funzione sana successiva non riceve aggiornamenti;
spostandola prima riceve il suo limite 2. Sostituire null con FIXED permette
entrambi gli aggiornamenti. Per DEPLOYMENT il resolver già normalizza null a
FIXED.

**Decisione approvata:** interpretare una modalità omessa/null come FIXED nel governor
Rust, anche per EXTERNAL/LOCAL. La funzione usa la concorrenza configurata e le
altre continuano a essere controllate. Conservare il blocco salvato e il JSON
restituito dall’API: non normalizzare pubblicamente la configurazione come
effetto collaterale. Nessun cambiamento a SDK, default dei moduli o API valida.

Differenza osservabile: con questo input Java interrompe il ciclo, Rust lo
completa. Alternativa: riprodurre l’interruzione Java tramite un errore gestito,
senza far terminare il processo Rust.

## D22 — Minimo superiore alla concorrenza configurata

Con concorrenza della funzione 4 e minimo del controller 10, BUDGETED raggiunge
Math.clamp con min > max e fallisce; anche una seconda funzione BUDGETED valida
non riceve aggiornamenti nel ciclo. SOJOURN fallisce con minimo 10 e massimo
esplicito incompatibile, ma il suo errore è isolato alla singola funzione.
La normalizzazione DEPLOYMENT non rimuove il conflitto con concorrenza 4.

**Decisione approvata:** nei calcoli BUDGETED/SOJOURN limitare prima il minimo al tetto della
funzione, poi applicare l’eventuale massimo. Nell’esempio il campo ammesso dal
controller diventa [4,4], senza eccezione. La concorrenza configurata resta il
limite superiore, come negli altri controller e nell’autorità della capacità.
Conservare input e configurazione salvata; nessun nuovo rifiuto API o modifica
agli SDK. I limiti coerenti mantengono lo stesso comportamento.

Non cambia la regola del budget: le quote minime aggregate possono superarlo,
come già previsto da Java. Non si introduce il limite globale fisico D15.
Alternativa: riprodurre il fallimento Java e il suo ambito di interruzione.

## Motivo della decisione

Sono correzioni a comportamenti Java osservabili, non semplici refactoring.
Il [registro delle decisioni](../ROADMAP.md) richiede di riportare all’utente
un cambio pubblico sostanziale prima di implementarlo. La D20 sulle somme dei
timer è distinta ed è stata anch’essa approvata esplicitamente dall’utente.
