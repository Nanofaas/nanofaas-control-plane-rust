# CLI Rust per ricetta

Il riferimento per la CLI è [Java 848c8421](https://github.com/Nanofaas/nanofaas/commit/848c842156e41e2ac1263815e39059600245a526).
Le ricette Rust mantengono lo schema `kind: nanofaas-rust` versione 1.
Il driver convalida la selezione del server e passa a Cargo soltanto le
funzionalità client pertinenti. Il client non dipende dal control plane.

## Riproduzione

Usare un checkout pulito e directory di destinazione nuove o vuote.
Per il confronto occorrono Python 3 con PyYAML e un checkout Java del commit
indicato. Impostare `JAVA_ROOT` sulla radice di quel checkout.

```sh
cargo fetch --locked
cargo test --locked -p nanofaas-cli -p xtask
cargo test --locked -p nanofaas-cli --all-features
for name in cli-core cli-admin cli-offload; do
  cargo run --locked -p xtask -- recipe cli --recipe "recipes/$name.yaml" --output "target/check/$name"
done
python3 scripts/verify-cli-api.py --java-root "$JAVA_ROOT" --bin-root target/check
cargo run --locked -p xtask -- recipe assemble --recipe recipes/cli-offload.yaml --output target/full
cmp target/full/cli/nanofaas target/check/cli-offload/nanofaas
```

La build autonoma funziona anche sulle ricette esistenti senza il campo
`controlPlane.cli`. Con il campo assente o falso, l’assembly produce solo il
server nella destinazione storica. Con il campo vero, ogni sottodirectory
contiene il proprio eseguibile e `artifact-manifest.json`. Il manifest della
CLI riporta la selezione completa, le feature Cargo, la revisione, il target,
il profilo, le dimensioni e SHA-256. La pubblicazione è separata per artefatto.
Se la seconda build fallisce, il server può essere già presente.

## Comandi

| Ricetta | Funzioni disponibili |
| --- | --- |
| `cli-core` | `fn`, `deploy`, `invoke`, `exec`, `control-plane info` e `control-plane contract` |
| `cli-admin` | Core più `enqueue`, diagnostica della coda sincrona e `control-plane config get, validate, patch` |
| `cli-offload` | Core più `build-metadata`, `forecast trace`, `p2p`, `offload` e `invoke --show-routing` |

`invoke` ed `enqueue` accettano più opzioni `--metadata CHIAVE=VALORE`. Le
chiavi devono essere distinte e non vuote. La diagnostica va su stderr.
Le build da ricetta usano 0 per il successo, 1 per gli errori di esecuzione
e 2 per gli errori di sintassi. La build ordinaria senza ricetta conserva
`enqueue`, la configurazione runtime e il codice storico 70 per gli errori
di esecuzione.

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
