# Completamento HTTP warm e compatibilità callback

Il riferimento per i sei SDK, il watchdog e il control plane Java è
`713ccce428f4449cca0063ba9f0926710a7315c9` ([Java #371](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/371)).
Il [confronto dei package](control-plane-packages.md) documenta la consegna strutturale.
La baseline Rust per l’upgrade è `e5a067cf3615f41e209520b72a4544c2cfa6ac9a`.

| Corpus upstream | SHA-256 |
| --- | --- |
| `sdks/runtime-contract/failure-wire-corpus.json` | `ad13c1752152a7b643924ffe8feaf4d30e1b0140758d6a8dda747670e1bafd8b` |
| `sdks/runtime-contract/saturation-wire-corpus.json` | `93c1851447dec95d0d2d8841f4957845ca643133f7071cf64b281f6658aefbc2` |

## Comportamento e upgrade

Kubernetes, Docker e containerd allestiscono i runtime warm con `WARM=true`.
`CALLBACK_URL` è riservata e viene omessa anche quando compare nell’ambiente
della funzione registrata. Le tre vecchie impostazioni
`nanofaas.{k8s,container-local,containerd}.callback-url` e i relativi nomi
di ambiente producono un avviso per proprietà all’avvio. Il recupero Kubernetes
rimuove la voce legacy dal template del container funzione con una patch
vincolata alla `resourceVersion`, preservando le variabili estranee
alla configurazione gestita e i sidecar.

Il watchdog one-shot e le immagini precedenti possono ancora consegnare a
`POST /v1/internal/executions/{id}:complete`. Il primo risultato valido
determina l’esito. Una risposta persa dopo l’avvio può causare un nuovo
tentativo dello stesso execution ID. La capacità fisica si libera quando
termina il trasporto del tentativo.

Su Docker Engine 29.10.1 Linux ARM64 sono stati eseguiti i due control plane
Rust e due immagini Go. Il candidato Docker usa la configurazione warm
del commit `a5114a0`. L’SDK Go legacy viene da
`2ecd0e8ae298569347a18b292f0db3a0d473e7f0` con ID immagine
`sha256:2dc640dd5785bf9acd302d5552f73f18c66ff491cc518a0561c3e0fc4bb9b223`.
L’immagine corrente viene dal riferimento Java sopra con ID
`sha256:255db41521af8cf972b6afeaf77ff4df318ef8b14db7108e3a3d4bad3c058c1b`.
Ogni riga ha un tentativo fisico, polling terminale `success` e replay
con lo stesso status e payload.

| Control plane Rust e immagine Go | `CALLBACK_URL` effettiva | Status applicativo | Callback osservati |
| --- | --- | ---: | --- |
| Precedente, immagine corrente | Presente | 200 | 0 |
| Precedente, immagine legacy | Presente | 200 | 1, ACK 204 |
| Aggiornato, replica legacy recuperata | Presente | 404 | 1, ACK 204 |
| Aggiornato, stessa immagine legacy dopo rollout | Assente | 500 | 0 |

Il candidato ha recuperato la stessa replica Docker dal catalogo.
Un `PATCH` del timeout ha forzato il rollout e il nuovo container esponeva
`WARM=true` e il nuovo `TIMEOUT_MS`. La compatibilità Docker è stata eseguita
contro il daemon. Kubernetes è coperto da fixture HTTP sul client reale.
Containerd è coperto dalla matrice Linux e dalle fixture provider, con
due prove dipendenti dal daemon marcate come ignorate.

## Confronto SDK e watchdog

| SDK | Control plane Rust | Control plane Java |
| --- | --- | --- |
| Java Spring | 4 combinazioni, 0 callback | 4 combinazioni, 0 callback |
| Java Lite | 4 combinazioni, 0 callback | 4 combinazioni, 0 callback |
| Go | 4 combinazioni, 0 callback | 4 combinazioni, 0 callback |
| JavaScript | 4 combinazioni, 0 callback | 4 combinazioni, 0 callback |
| Python | 4 combinazioni, 0 callback | 4 combinazioni, 0 callback |
| Rust | 4 combinazioni, 0 callback | 4 combinazioni, 0 callback |

I probe in `scripts/check_sdk_*_local.py` provano le quattro combinazioni di
ambiente `CALLBACK_URL` e header `X-Callback-Url` sul runtime. Per il corpo
`{`, tutti i runtime hanno restituito direttamente HTTP 400, codice
`INVALID_JSON` e un messaggio, con zero avvii dell’handler. I casi validi
200, 404 e 500 hanno esito `success`. I due SDK Java hanno superato anche
il caso binario 201 con valore `AP+A` e `encoding=base64`. Ogni caso ha
avuto due dispatch per lo stesso execution ID e un replay senza terzo
dispatch. I risultati coincidono dopo normalizzazione dei nomi header.
Rust restituisce le chiavi dell’envelope in minuscolo. Java conserva
grafie come `Content-Type`, `Etag` ed `ETag` su alcuni runtime.

Con una risposta upstream 400 priva del marker funzione, entrambi i gateway
hanno restituito HTTP 502 e `EXTERNAL_ERROR`. Con una risposta upstream 429
`RUNTIME_CALLBACK_SATURATED` entrambi hanno conservato codice, messaggio e
`Retry-After: 1`. Il carico Python con il lockfile upstream ha superato
480 invocazioni e altrettanti replay, con 960 dispatch e zero callback.
Le chiavi e gli esiti sono tornati a zero dopo 2,12 s.

Il watchdog upstream è stato avviato senza `WARM`, con il comando STDIO
della fixture upstream e un execution ID già in dispatch. È terminato
con codice 0 dopo un unico callback con ACK 204. Il risultato è rimasto
`ONE-SHOT` dopo la risposta HTTP tardiva. Durante il trasporto una seconda
invocazione è stata rifiutata con 429. Dopo il drain è tornata ammissibile
e il replay ha restituito l’esito originario.

```sh
python3 scripts/check_watchdog_one_shot_local.py \
  --server-binary "$SERVER_BINARY" \
  --watchdog "$WATCHDOG" \
  --stdio-handler "$JAVA_ROOT/runtimes/watchdog/tests/fixtures/stdio_handler.py"
```

Gli SDK si compilano da una copia del riferimento Java. I probe prendono
i percorsi degli artefatti con `--help`. Per una build legacy disponibile,
`--callbacks` verifica la consegna reale. Le prove binarie dei due SDK Java
usano anche `--binary-envelope`. Il producer Gradle 0.1.5 ha assemblato
localmente `roman-numeral` Java Lite con `assembleRecipe` in modalità JVM.
L’output include il pacchetto della funzione e `distribution.json`.
Il pacchetto è stato avviato tramite `launch.args`. L’invocazione attraverso
il control plane Rust ha restituito HTTP 200 e `{"roman":"XXIV"}`.

La ricetta Rust `docker-one-shot` è stata assemblata a `741553f`
e provata separatamente su Docker Engine 29.10.1 con il workload Rust del
riferimento Java. Lo script ricava l’ID dal daemon dopo il caricamento
dell’archivio. Supporta sia l’ID basato sulla configurazione sia il digest
del manifesto OCI. Sono passati `legacy-scheduled`, `legacy-mesh-forward`
e `mesh-forward`. Le invocazioni hanno restituito `42`. Entrambe le prove
di inoltro hanno usato il venditore con tasso locale e cloud del buyer
a zero. I control plane sono usciti con codice 0 e le repliche gestite
sono state rimosse a fine prova.

## Misura breve del core

Build `release`, Linux ARM64, preset `core`. Il comando
`check_core_workload_local.py --composition core` ha prodotto gli stessi
sette risultati su entrambe le versioni. Il caso retry ha richiesto due
chiamate upstream. In `measure_local.py --smoke` tutte le richieste sono
state completate e i cinque contatori di ownership sono tornati a zero.

| Revisione | Eseguibile (byte) | Picco RSS (MiB) | Drain prova / ciclo (s) |
| --- | ---: | ---: | ---: |
| `e5a067c` | 8.105.704 | 4,61 | 30,049 / 29,969 |
| `59626ab` | 8.104.712 | 4,62 | 30,042 / 29,970 |

- SHA-256 baseline `d289e73f5946718cff100a00c28fbb22079a00f4f382c6d20fb28698ae91ccea`.
- SHA-256 candidato `9ad4e29a053fd4d9c30734a8a95f290f556de70e8f0a9a6e0422caa903759056`.

Il commit successivo `741553f` riguarda il recupero del provider Kubernetes,
che il preset core esclude. I limiti dei controlli architetturali e la
procedura della misura sono descritti nelle [prove dei package](control-plane-packages.md).

## Verifiche Rust su Linux ARM64

La suite `cargo test --locked --offline --workspace --no-fail-fast`
ha superato 1.987 test con 31 ignorati. I test
`callback_review`, `callback_ownership_review` e `retry_callback`
coprono insieme 19 casi, compresi i due ordini di arrivo tra callback e
HTTP e il rifiuto di un tentativo vecchio. La matrice separata ha superato
1.760 test Docker e moduli opzionali, 59 test containerd e 401 test
Kubernetes. L’applicazione della patch di recupero è stata controllata
anche con `k8s.io/apimachinery` v0.35.10. La strategia di merge
rimuove la voce dal container funzione e conserva il sidecar e le altre
variabili.

Le cinque OpenAPI rigenerate coincidono byte per byte con le corrispondenti
versioni strutturali di ciascun progetto. Le selezioni dei moduli coincidono
tra Java e Rust. Restano le differenze di copertura riportate nel
[confronto dei package](control-plane-packages.md#confronto-finale-della-composizione-e-dellopenapi).
La rotta interna di callback è esercitata via HTTP e rimane fuori dalle OpenAPI
pubbliche.

Il controllo architetturale ha passato 14 fixture delle dipendenze, 2.117
grafi Cargo su macOS ARM64, 30 test del checker Rust e 11 regole sorgente
sul diff finale. Restano 11.671 riferimenti fuori dalla risoluzione del
checker sorgente. Il perimetro delle regole su macro, codice generato e
test è documentato nel [contratto architetturale](../architecture/README.md).
L’inventario Java mantiene 2.676 coppie uniche sorgente e metodo.
