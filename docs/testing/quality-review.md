# Revisione del porting e copertura

Baseline sorgente `cd12984`. La revisione copre i file tracciati a questa
revisione, verificabili con `git ls-tree -r --name-only cd12984`. Ogni lotto
registra i percorsi effettivamente letti, i rilievi e la verifica. Un file può
essere confermato senza modifiche. I file aggiunti dal lavoro si rivedono al
momento dell’integrazione.

| Lotto | Confini della revisione | Stato |
| --- | --- | --- |
| Protocollo | `crates/protocol`, tipi wire e parser condivisi | In revisione |
| CLI e distribuzione | `crates/cli`, `xtask`, ricette e comandi di packaging | Da rivedere |
| Core | Registro, catalogo, API, dispatch, retry, callback, pool, code e controllo carico | Da rivedere |
| Moduli opzionali | Provider, P2P, forwarding, offload, forecasting e composizione | Da rivedere |
| Verifiche e documentazione | Test e fixture, script, tool, oracoli, documenti e file radice | Da rivedere |

DeepSeek via Claude Code riceve incarichi circoscritti con effort `xhigh`.
Codex legge sorgenti e patch, controlla ownership e lifecycle e verifica
localmente. I fix con regressione, le semplificazioni e i rinomini interni
sono incrementi separabili. I nomi pubblici e wire seguono i contratti
esistenti. SDK e NanoLab seguono il perimetro della consegna precedente.

## Misura di copertura

Il target è almeno 90% di copertura di riga sul codice Rust del prodotto.
Cargo LLVM Cov 0.9.3 e il componente LLVM della toolchain misurano il
workspace e le composizioni pubbliche Linux x86_64. I manifest vietano
alcune combinazioni di provider, quindi la misura va eseguita su build
legali che insieme esercitano tutti i moduli. Il backend containerd nel
crate esterno al workspace fa parte del prodotto quando è selezionato.

La baseline core si ottiene con:

```sh
cargo llvm-cov --workspace --locked --offline --json --output-path target/coverage-core.json
```

Per le composizioni si parte dai manifest e dalle ricette, con una prova
per ogni percorso che cambia il codice compilato. La copertura aggregata
riporta numeratore e denominatore a partire dalle linee uniche per percorso
e numero riga. I report di composizione restano consultabili per far
emergere percorsi specifici con bassa copertura. Protocollo, CLI, control
plane, backend containerd e tooling di distribuzione vanno riportati anche
separatamente. Si documentano codice condizionale, test inline, sorgenti
generate e processi terminati senza possibilità di scrivere il profilo.
Il report di accettazione distingue il codice mai compilato dal codice
strumentato ma mai percorso.

La misura iniziale del workspace sulla baseline ha eseguito 1.750 test
con 19 ignorati. LLVM ha contato 45.958/52.155 righe strumentate
(88,12%). La CLI risultava a 0/2.304 righe. Le esecuzioni dei figli
con ambiente isolato hanno scritto file di profilo fuori dalla
directory raccolta da Cargo LLVM Cov. Il dato quantifica lo stato
iniziale dello strumento e richiede una nuova misura per l’accettazione.

Un processo figlio strumentato deve ereditare `LLVM_PROFILE_FILE` anche
quando il test isola la configurazione applicativa con `env_clear()`.
Le prove di copertura devono verificare che esistano profili del processo
figlio prima di attribuirgli linee eseguite. L’iniziale uso di un
`TMPDIR` contenente `..` ha fatto divergere due percorsi confrontati da
una fixture CLI. I comandi locali usano un percorso assoluto canonico.

## Primo fix verificato

Rivisti `crates/protocol/Cargo.toml`, `src/lib.rs`,
`src/java_duration.rs`, `src/java_integer.rs` e
`tests/function_env.rs` nel crate protocollo. Le responsabilità
restano nei tipi wire e nei parser puri. Nessuno stato o lock.

Il parser delle durate sommava le componenti in un ordine diverso
da Java e poteva rappresentare in `i128` una durata fuori dai limiti
Java dopo la normalizzazione della frazione o il cambio di segno.
Il confronto con JDK 25 conferma due esempi rifiutati e due valori
validi estremi. I due test di regressione falliscono sul sorgente
iniziale e passano con il fix. Passano tutti gli otto test del crate,
fmt e Clippy stretto sui suoi target.
