# D16 — Mantenimento del cambio di scheduler a caldo

Stato: proposta respinta il 2026-12-02. L’utente ha scelto «Mantieni anche il
cambio a caldo». Il port conserva quindi il controllo di switching del motore
in M3 e l’integrazione HTTP runtime-config in M5. L’incarico corrente copre
soltanto il passaggio coda/dispatch; worker e switching seguono in incrementi
separati, senza riduzione del perimetro.

## Utilizzi verificati

Ricerca locale in NanoFaaS alla baseline
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205` e NanoLab al commit
`d9f768b393eb1c8e10f94f0fe313319d2cea7ee5` (checkout pulito).
È una verifica dei sorgenti, non una rilevazione delle installazioni operative.

- Java espone il cambio attraverso `SchedulerRuntimeConfigExtension`, namespace
  `scheduler` del modulo `runtime-config`. Il commit della modifica chiama
  `SchedulerControl.switchTo`. La CLI offre PATCH generiche ai namespace.
- NanoLab ha un utilizzo esplicito: `tasks/soak/scheduler_switch.py` esegue PATCH
  amministrative e verifica la strategia e le metriche. Il preset
  `memory-soak-scheduler-switch-container.yaml` alterna `per-function` e
  `shared-queue`, con 1.000 cambi distribuiti nella fase di carico.
- Il driver è opt-in: `tasks/soak/runtime.py::scheduler_switch_step` restituisce
  `None` se il protocollo non dichiara `scheduler_switch`.
- La matrice ordinaria di confronto runtime documentata nel README di NanoLab
  mantiene `per-function` e disabilita esplicitamente lo switching.
- Nei sorgenti Java esaminati non risultano chiamanti automatici di `switchTo`
  nell’autoscaler o nel controllo della concorrenza. Esistono numerosi test del
  contratto e benchmark specifici dello switching.

## Alternativa valutata e respinta

Mantenere entrambe le strategie e la selezione iniziale; rendere la strategia
immutabile per la vita del processo Rust. Per cambiarla serve un riavvio.
Le altre capacità del modulo `runtime-config` rimangono nel perimetro del port.
SDK, Java e NanoLab restano invariati.

Si eliminerebbero ricostruzione dell’indice candidato, budget di ricostruzione,
rollback, epoch delle selezioni a cavallo del cambio, observer e metriche dei
cambi. Restano necessari prenotazioni, cancellazione concorrente, delayed work,
deadline e rilascio delle lease: lo switching non è l’unica fonte di complessità.
Nessun risparmio di RSS o dimensione dell’eseguibile è stato misurato.

L’alternativa avrebbe introdotto uno scostamento pubblico: PATCH dello scheduler
non disponibile e scenario NanoLab di switching non applicabile a Rust. Il
riavvio conserva inoltre i limiti della persistenza volatile delle esecuzioni
e non equivale a una migrazione trasparente della coda. Avendo mantenuto il
cambio a caldo, il port deve verificare conservazione del lavoro pendente,
invalidazione delle selezioni precedenti al cambio e prosecuzione dei tentativi
già avviati. Queste prove appartengono a M3; il contratto HTTP appartiene a M5.
