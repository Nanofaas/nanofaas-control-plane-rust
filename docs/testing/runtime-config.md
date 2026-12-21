# Configurazione a caldo

Selezionare `runtime-config` nella ricetta del server, quindi impostare
`NANOFAAS_ADMIN_RUNTIMECONFIG_ENABLED=true`. L'API di amministrazione è disabilitata
per impostazione predefinita. Il server core privo del modulo rifiuta l'opzione.
Le modifiche durano fino al riavvio del processo.

## Leggere e modificare una configurazione

Con un server locale in ascolto sulla porta 8080, leggere la revisione corrente
e validare una proposta senza applicarla.

```sh
url=http://127.0.0.1:8080/v1/admin/runtime-config
curl -fsS "$url"
curl -fsS --json '{"rateMaxPerSecond":30}' "$url/control-plane/validate"
```

Per applicarla, sostituire `0` con il valore di `revision` appena letto.

```sh
curl -sS -X PATCH --json '{"expectedRevision":0,"values":{"rateMaxPerSecond":30}}' "$url/control-plane"
```

La revisione è condivisa fra i namespace. Il worker accetta una PATCH in
esecuzione e una in attesa. Il proprietario dei valori applica l'aggiornamento
sotto il controllo della transazione. La revisione avanza solo al successo.
Il servizio controlla il namespace prima di delegare la modifica al proprietario.

Il [contratto OpenAPI](../../platform/modules/runtime-config/openapi/runtime-config.json)
descrive le risposte. Gli errori del modulo contengono `error` e `message`.

| HTTP | Codice | Azione |
| --- | --- | --- |
| 400 | `INVALID_RUNTIME_CONFIG_REQUEST` | Controllare JSON, `expectedRevision` e `values`. |
| 404 | `RUNTIME_CONFIG_NAMESPACE_NOT_FOUND` | Verificare i namespace nella risposta GET. Se anche la radice risponde 404, verificare modulo e opzione di avvio. |
| 409 | `RUNTIME_CONFIG_REVISION_CONFLICT` | Leggere `currentRevision`, rileggere i valori e ricalcolare la modifica. |
| 422 | `RUNTIME_CONFIG_VALIDATION_FAILED` | Correggere i valori elencati in `errors`. |
| 503 | `RUNTIME_CONFIG_BUSY` | Attendere prima di riprovare. |
| 503 | `RUNTIME_CONFIG_APPLY_FAILED` | Controllare `detail` e rileggere lo stato. |

## Composizione e verifiche

Rust compone i moduli alla compilazione. Il [registro statico](../../platform/modules/runtime-config/api/mod.rs)
definisce i nomi disponibili per le metriche e gli snapshot. L'[adattatore](../../platform/control-plane/app/src/adapters/runtime_config/runtime_config.rs)
collega i proprietari attivi. `control-plane` è sempre presente con il modulo
attivo. `scheduler` richiede una coda. `sync-queue` e `forecasting` dipendono
dai rispettivi moduli e dalla loro configurazione. Aggiungere un namespace
richiede di aggiornare registro, adattatore e test di composizione.

```sh
cargo test --locked --manifest-path platform/modules/runtime-config/Cargo.toml --all-features
cargo test --locked -p nanofaas-control-plane --no-default-features --features runtime-config --test runtime_config
cargo test --locked -p nanofaas-control-plane --no-default-features --features runtime-config,sync-queue,async-queue,forecasting,offload --test runtime_config --test openapi_routes --test m3_openapi_composition
cargo test --locked -p nanofaas-cli --all-features --test cli_contract runtime_config
```

Le prove HTTP usano il loopback. La CLI usa risposte controllate. Questi test
verificano il comportamento locale e la composizione delle API. Le campagne
di carico e le prove su cluster richiedono un ambiente separato.
