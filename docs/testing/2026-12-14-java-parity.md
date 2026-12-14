# Verifica di parità del 14 dicembre 2026

Il confronto parte da Rust `34f4637` e Java `31a3efb`. Le riproduzioni
usano server HTTP locali, un backend di prova e API dei provider simulate.
Le prove di configurazione di containerd girano su Linux. Non occorre
avviare un cluster Kubernetes per riprodurre la sostituzione del catalogo.

| Issue | Riscontro sulle versioni di partenza | Verifica e intervento |
| --- | --- | --- |
| #1 · routing | Entrambi restituiscono già JSON per 404 e 405 | `routing_errors_match_the_java_json_contract` distingue `NOT_FOUND` con URL, `METHOD_NOT_ALLOWED` e `FUNCTION_NOT_FOUND` |
| #2 · scaling | Rust lasciava irrisolti i default di DEPLOYMENT. Entrambi proteggevano già le repliche durante un piano one-shot | [Default e target](java-test-port/resolver-scaling-difference.md) allineati su registrazione e PATCH. PUT delle repliche e PATCH concorrenti restituiscono 409 `REPLICA_CONTROL_OWNED` senza mutare il catalogo |
| #3 · nodo di esecuzione | Entrambi espongono già `X-NanoFaaS-Execution-Node` per il nodo verificato | `offload_ready_assignment_crosses_http_once` e le prove Java verificano prima risposta, replay idempotente e una sola invocazione del backend. In assenza di attribuzione verificata l’header resta assente |
| #4 · stato delle repliche | Entrambi scartano già la risposta della registrazione precedente | `replica_route_discards_a_response_from_a_replaced_generation` blocca la lettura, sostituisce la funzione e rilascia la risposta obsoleta. La prova Java copre anche la lettura successiva |
| #6 · timeout | Entrambi accettavano durate che eccedono il massimo rappresentabile in nanosecondi con segno | I provider Docker e containerd accettano durate positive fino a 9 223 372 036 854 775 807 ns e segnalano la proprietà fuori intervallo all’avvio. Java misura il tempo trascorso nella sonda HTTP |
| #7 · risposta 413 | Con `Content-Length` entrambi potevano chiudere con reset | [Prova di ingresso](java-test-port/control-plane-api.md) con invio separato di intestazioni e corpo e lettura fino a EOF. Entrambi scartano il corpo in streaming entro i limiti indicati sotto |
| #8 · Prometheus | Java esponeva le sette famiglie. Rust le ometteva | [Quattro metriche one-shot](java-test-port/offload-timing.md) e [tre metriche P2P](java-test-port/p2p-membership.md) in BASIC, ADVANCED e SOAK. Gli esiti censurati restano esclusi dal timer operativo e i peer usciti perdono la serie RTT |

## Limiti osservabili

- Il riavvio conserva i dati già salvati. Un PATCH successivo applica
  la normalizzazione alla configurazione risolta. Un controllo esplicito
  senza modalità equivale a `FIXED` e scarta il target. Per mantenerlo
  occorre una modalità che lo usi, ad esempio `STATIC_PER_POD`.
- Con limite di ingresso di 64 byte e corpo di 100 byte inviato 20 ms
  dopo le intestazioni, prima della modifica ciascun server ha prodotto
  un reset su 50 richieste con lunghezza dichiarata. Dopo la modifica
  ciascuno ha restituito 413 fino a EOF in 50 prove con lunghezza dichiarata
  e 50 con codifica chunked. Per lunghezze dichiarate eccessive l’attesa
  massima è un secondo. Oltre il limite di scarto (16 MiB predefiniti) o
  con `Expect` la risposta è immediata e la connessione può chiudersi prima
  che il client abbia finito di scrivere.
  I limiti in `container_readiness.rs` e `docker_engine.rs` restano invariati.
  In quei percorsi il control plane è il client e scarta risposte eccessive
  dei servizi locali. Non deve consegnare un 413 al mittente.
- Lo scrape attende il registro dei peer per un massimo di un secondo.
  Se la lettura scade, lo scrape restituisce le altre metriche e omette
  quelle dei peer per quel campione.
- Rust misura le aste avviate. Per alcuni rifiuti prima dell’asta Java
  genera un esito sintetico che compare nei timer. La scheda one-shot
  specifica il caso e il motivo della differenza.

## Riproduzione delle prove Rust

```sh
cargo test --locked --workspace --no-fail-fast
cargo test --locked -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue,concurrency-control --lib
cargo test --locked -p nanofaas-control-plane --no-default-features \
  --features build-metadata,runtime-config,async-queue,sync-queue,concurrency-control,autoscaler,p2p-discovery,container-deployment-provider,forecasting,forecasting-wasm,offload \
  --lib --test p2p_membership_process --test offload_runtime_process
```

La suite Kubernetes richiede indirizzi di loopback secondari e un utente
senza privilegi per verificare un certificato illeggibile. La prova Java
completa usa JDK 25 e `./gradlew test releaseChecks -PcontrolPlaneModules=all`.
