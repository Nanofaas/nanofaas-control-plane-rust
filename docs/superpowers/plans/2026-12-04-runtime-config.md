# Runtime-config and hot scheduler switching

NanoFaaS exposes runtime config through the Java CLI, the scheduler-switch
scenario and HTTP. Port the opt-in `runtime-config` surface with both the
`control-plane` namespace and the `scheduler` namespace when a queue engine is
present. The scheduler already has two Rust strategies and a tested switch
operation. The admin path must call that operation and report the active
strategy after it commits. Restart restores the configured start strategy.
[Pinned HTTP contract](https://github.com/Nanofaas/nanofaas-control-plane-java/blob/8a681ff4a83badd28f8350f68f227737e8cb5ce8/platform/modules/runtime-config/openapi.yaml) · [NanoLab scenario](https://github.com/Nanofaas/nanofaas-control-plane-java/blob/8a681ff4a83badd28f8350f68f227737e8cb5ce8/docs/experiments/scheduler-switching-2026-09/NANOLAB.md)

The admin transaction owns request admission, revision checking and coherent
snapshot publication. The scheduler retains its switch commit point, and the
existing quota and rate owners keep their live counters. A new cap replaces the
old limit while preserving outstanding reservations. Keep the optional
composition and startup flag explicit. Attach additional namespaces when a
ported module provides one and has integration evidence.

The invocation owner now reads the six execution, input-byte and waiter limits
under the same lock as its counters. The test lowers all three global limits
while reservations are held, verifies that they remain live and checks the
refusal and reopening of admission as the reservations drain. The runtime-config
transaction will use this owner for limit updates.

Acceptance starts with feature and flag absence, GET/validate, both scheduler
directions with pending work, stale revision, a failed switch, and a fresh
process restart. After wiring the admission settings, add shrinking a limit
below current usage, subsequent release and new admission, and invalid pairs.
Check one active PATCH plus one waiting PATCH, a prompt 503 for excess work,
and the committed revision after an accepted caller disconnects. Exercise the
same operations through the CLI as its M5 commands are wired.

The original service throws from `Map.copyOf` before its namespace validator
for a null value inside a JSON object. Preserve the presence of that key
through parsing and return the namespace's validation error with HTTP 422.
Cover null scheduler strategy and null rate limit on both validation and
PATCH. Assert unchanged revision and a succeeding valid switch.
[Java issue #318](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/318) · [Original service fixture](../../../tools/java-oracles/runtime-config-null-validation/README.md)

## Riproduzione locale

```sh
cargo test --locked -p nanofaas-control-plane --no-default-features \
  --features runtime-config,async-queue,sync-queue --lib --test runtime_config
cargo test --locked -p nanofaas-control-plane --no-default-features \
  --features runtime-config --test runtime_config
cargo test --locked -p nanofaas-cli --test cli_contract \
  runtime_config_cli_discovers_capability_and_reads_only_missing_revision
cargo run --locked -p nanofaas-control-plane --no-default-features \
  --features runtime-config,async-queue,sync-queue -- \
  --nanofaas.admin.runtime-config.enabled=true --dump-config
```

Le API `/v1/admin/runtime-config` richiedono la feature `runtime-config`
e l'opzione di avvio mostrata sopra. Le prove HTTP usano il loopback.
La ricreazione del server rilegge la strategia iniziale e azzera la revisione.
A feature compilata e route disabilitate, Prometheus espone revisione e timer
a zero come nella baseline Java. Il worker admin viene creato solo quando
le route sono abilitate. Il core esclude il modulo e la sua OpenAPI.
Il test di saturazione interno verifica due transazioni ammesse e il commit
dopo la cancellazione del chiamante. La quinta prova HTTP del profilo con
entrambe le code mantiene un tentativo esterno aperto durante il cambio
di scheduler e verifica che la chiamata pendente parta una sola volta
dopo il rilascio del primo tentativo. Il rifiuto interno del motore è
coperto nel test del motore. La risposta HTTP di quel caso resta da verificare.

La CLI espone `control-plane config get [namespace]`,
`control-plane config validate <namespace> -f <file>` e
`control-plane config patch <namespace> -f <file>`. Il file accetta una
mappa di valori oppure un oggetto con `expectedRevision` e `values`.
Se manca la revisione, `patch` la legge dallo snapshot corrente. I tre
comandi usano il client HTTP esistente con il suo limite sui corpi e
controllano la disponibilità delle operazioni dal documento OpenAPI.
La suite CLI ha avuto 69 test passati e due ignorati. Una prova con entrambi
gli eseguibili Rust su loopback ha verificato lettura, validazione, cambio
dello scheduler, gestione della revisione obsoleta e rifiuto di un valore
nullo senza modifica dello snapshot.
