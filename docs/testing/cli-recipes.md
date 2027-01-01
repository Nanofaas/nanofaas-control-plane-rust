# CLI Rust per ricetta

La sonda [verify-cli-api.py](../../scripts/verify-cli-api.py) fissa la revisione Java di riferimento in `JAVA_COMMIT`.
Le ricette Rust usano lo schema v3 con il [plugin Gradle](../../README.md#cli-selezionata-dalla-ricetta).
Il driver convalida la selezione del server e passa a Cargo soltanto le
funzionalità client pertinenti. Il client non dipende dal control plane.

## Proprietà dei moduli

Ogni selezione pubblica ha un `module.properties` sotto
[`platform/modules/`](../../platform/modules).
I provider `container-deployment-provider`, `containerd-deployment-provider` e
`k8s-deployment-provider` hanno descrittori separati e condividono il contratto
e i comandi di [managed-deployment](../../platform/modules/managed-deployment).
La ricetta ammette zero o un provider. Senza provider restano disponibili
le funzioni esterne. La CLI richiede sempre una ricetta, anche per il solo core.
Gradle passa la selezione risolta a `xtask`, che genera il workspace isolato
e verifica il binario. Il progetto Cargo ordinario esclude la CLI.
Il runtime di esecuzione è obbligatorio ed è escluso dalle 13 selezioni.
I contratti Rust rimangono in `api.rs`. Come in Java, async-queue e forecasting-wasm
non definiscono tipi di contratto propri.

| Proprietario | Responsabilità di `cli/` |
| --- | --- |
| `managed-deployment` | `fn replicas` e `fn resources` per i tre provider |
| `async_queue` | Accodamento, verifica della capacità del server e richiesta HTTP |
| `sync_queue` | Diagnostica del rifiuto di invocazione |
| `build_metadata` | Comando e lettura dei metadati |
| `runtime_config` | Amministrazione, validazione e conflitti di revisione |
| `forecasting` | Lettura e sostituzione delle tracce |
| `p2p_discovery` | Informazioni, stato e gestione dei peer |
| `offload` | Amministrazione, codici di uscita e intestazioni di routing |

La riga finale `cli=true` abilita la feature Cargo omonima quando la ricetta
seleziona il modulo. Il controllo confronta il resto del descrittore con
l’hash Java in `tests/composition/source.json`. Le altre sei selezioni hanno
`cli=false`. Per aggiungere un comando occorre dichiarare la feature in
`clients/cli/Cargo.toml`, registrare i sorgenti con `#[path]` e `#[cfg]`
nel client e aggiungere i test alla matrice delle ricette. I comandi amministrativi
forniscono nome, sintassi e parser. I comandi che estendono quelli esistenti
usano il parser condiviso. Il trasporto HTTP e le opzioni globali restano nel client.

Il server compone `platform/control-plane/core/http/api/openapi/core.json` e i frammenti di
`platform/modules/<owner>/openapi/` selezionati da `build.rs`. Le due varianti
offload restano alternative. Le prove HTTP con server simulato verificano
metodo e percorso, senza dimostrare la parità di ogni comportamento a runtime.

## Riproduzione

Usare un checkout pulito e directory di destinazione nuove o vuote.
Per il confronto occorrono jq, Python 3 con PyYAML e un checkout Java del commit
indicato. Impostare `JAVA_ROOT` sulla radice di quel checkout.

```sh
cargo fetch --locked
cargo test --locked -p xtask
mkdir -p target/check
for name in cli-core cli-admin cli-offload; do
  root="$PWD/target/reports/$name"
  ./gradlew assembleRecipeCli "-Precipe=recipes/$name.yaml" "-PrecipeCliOutput=$root"
  artifact=$(jq -er '.components[] | select(.kind=="cli") | .artifact' "$root/distribution.json")
  ln -s "$root/$artifact" "target/check/$name"
done
python3 scripts/verify-cli-api.py --java-root "$JAVA_ROOT" --bin-root target/check
./gradlew assembleRecipe -Precipe=recipes/cli-offload.yaml -PrecipeOutput=target/full
artifact=$(jq -er '.components[] | select(.kind=="cli") | .artifact' target/full/distribution.json)
cmp "target/full/$artifact/nanofaas" target/check/cli-offload/nanofaas
```

La sezione `cli.build.mode: rust` include la CLI nella distribuzione completa.
Ogni componente ha un eseguibile e `artifact-manifest.json`. Il manifest della
CLI riporta la selezione completa, le feature Cargo, la revisione, il target,
il profilo, le dimensioni e SHA-256. La pubblicazione è separata per artefatto.
Se la seconda build fallisce, il server può essere già presente.

## Verifica continua del contratto Java

La CI di push e pull request verifica le tre ricette contro il commit
`java-sha` del [workflow](../../.github/workflows/ci.yml). I test controllano che il comando locale
e la CI usino lo stesso riferimento. Il workflow
[Java CLI contract](../../.github/workflows/cli-api.yml) esegue lo stesso
controllo ogni lunedì alle 05:21 UTC e su richiesta. Risolve `main` Java una
volta, registra lo SHA e lo usa sia per il checkout sia per le sonde.
L’esecuzione programmata include solo la verifica CLI, con permessi di
lettura e senza segreti di pubblicazione.

Per ripetere una verifica programmata, usare un checkout Java separato
allo SHA registrato nel log e riutilizzare i tre binari già compilati.

```sh
python3 scripts/verify-cli-api.py --java-root "$JAVA_ROOT" --bin-root target/check \
  --expected-java-sha "$JAVA_SHA"
python3 -m unittest discover -s scripts -p 'test_cli_reference.py'
```

Il verificatore segnala separatamente un checkout o un oracolo Java
incompatibile, le coppie metodo e percorso mancanti in Java o in Rust
e i comportamenti diversi osservati eseguendo la CLI Rust contro il server
simulato. La suite Python esercita anche il rifiuto di una rotta rimossa
dal documento Java.

## Comandi

| Ricetta | Funzioni disponibili |
| --- | --- |
| `cli-core` | `fn`, `deploy`, `invoke`, `exec` e `control-plane info`, `contract`, `metrics` |
| `cli-admin` | Core più `enqueue`, diagnostica della coda sincrona e `control-plane config get, validate, patch` |
| `cli-offload` | Core più `fn replicas`, `fn resources`, `build-metadata`, `forecast trace`, `p2p`, `offload` e `invoke --show-routing` |

`invoke` ed `enqueue` accettano più opzioni `--metadata CHIAVE=VALORE`. Le
chiavi devono essere distinte e non vuote. La diagnostica va su stderr.
Le build da ricetta usano 0 per il successo, 1 per gli errori di esecuzione
e 2 per gli errori di sintassi.

`offload status` ed `events EPOCH [--after N] [--limit N]` leggono lo stato.
Gli altri comandi modificano il server. Usare `offload --help` per gli
argomenti di `config`, `profile`, `clock-health`, `prepare`, `session start`,
`session prepare`, `session activate` e `drain-and-release`. Le revisioni
sono esplicite e il digest del profilo usa i byte originali del file JSON
(massimo 8 MiB). La CLI non ripete le mutazioni in caso di conflitto.

## Risultati locali

Rust `009381e`, toolchain 1.100.1, aarch64-apple-darwin, profilo dev con
`CARGO_PROFILE_DEV_DEBUG=0` e `CARGO_INCREMENTAL=0`. L’eseguibile offload
autonomo e quello dell’assembly completo coincidono byte per byte.

| Ricetta | Byte | SHA-256 |
| --- | ---: | --- |
| core | 17639712 | `9348cc701e43ea85531c2808a95fac0a971453b80d53ec120ed0b353b8e9e3b6` |
| admin | 17753392 | `272c042a9905e5742511adf1ef8c4f429b72bfd2ec8ed0cf24942888c84f0a00` |
| offload | 17836912 | `edf0fb2b655ed4cc7dbc25d1552a70da07926cc1528777863e2cf23c0f30bcd3` |

Il controllo confronta le coppie metodo e percorso dei documenti OpenAPI
Rust e Java. Tutte le 36 operazioni sono state inviate a un server simulato
locale dai tre eseguibili. Il verificatore completa le risposte sintetiche
delle funzioni con i valori predefiniti che il client tipizzato richiede.

Con server Java e Rust locali sono stati verificati stato, eventi, rilascio
senza repliche, forecast, metadati e stato P2P. Il server Rust ha usato il
probe di versione Docker del repository. Su Java sono stati verificati anche
registrazione LOCAL, invocazione con metadati, accodamento, recupero del
risultato e un conflitto di attivazione. La verifica non copre il ciclo
completo di allocazione con repliche gestite.

Su macOS la suite workspace ha riportato 26 fallimenti del control plane
nei test Docker, pool HTTP, Kubernetes e limiti di ingresso. Sul riferimento
`661b9e6` la stessa suite ha riportato 31 fallimenti. Tutti i 26 sono stati
riprodotti sul riferimento, inclusi quattro ripetuti separatamente. I test
CLI, xtask e i controlli architetturali sono passati.
