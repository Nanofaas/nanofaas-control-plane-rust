# Parità dello scheduler NanoFaaS Rust con Java Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dimostrare quali garanzie offre lo scheduler Rust in ogni composizione, collegare i test ai rispettivi proprietari e confrontare i comportamenti osservabili con la migrazione Java.

**Architecture:** `nanofaas-scheduler` è già una libreria di `platform/core` con motore, pending store e worker. Il control plane la abilita con almeno una coda e compila anche test che richiedono tipi privati dell'host. Ogni modulo possiede API, logica, estensione CLI e test, mentre le verifiche di composizione attraversano più componenti.

**Tech Stack:** Rust 1.100.1, edition 2024, Cargo con lockfile, Tokio, xtask, Python 3.11+.

**Spec:** [Design delle code](../specs/2026-12-02-queue-scheduler-design.md), [moduli selezionati](../../architecture/selected-modules.md), [runtime](../../testing/java-test-port/runtime-scheduler.md), [HTTP](../../testing/java-test-port/scheduler-http-composition.md). Base Rust esaminata `124cbcaf3bd95955187f5350fc097f3395e8ae50`. Coordinamento con `nanofaas/docs/superpowers/plans/2026-12-13-java-scheduler-core.md`.

## Global Constraints

- Usare un worktree pulito da `origin/main`, branch `test/rust-scheduler-parity`, copiando il piano se locale. Leggere `AGENTS.md`, `README.md`, `docs/ROADMAP.md` e il design collegato. Registrare lo SHA reale.
- Mantenere la baseline Java del design `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. Annotare separatamente il riferimento Java pre-estrazione `b8bfc505f1a41b9c3e209b5c0990d6bf3a836c4c` e lo SHA verificato dopo J4. Trattare Java in sola lettura durante le attività Rust.
- Lavoro previsto di verifica e documentazione. Conservare crate, feature, API, scheduler, CLI, SDK, CI e lockfile. Una lacuna riprodotta richiede un test mirato e un intervento separato con ambito motivato.
- Esecuzione locale, HTTP su loopback, nessuna VM, deploy, immagine pubblicata o test sul server di inferenza. Preparare le cache prima dell'offline. Registrare OS, target, toolchain e feature.
- Verificare solo le identità esplicite della ricetta, comprese le dipendenze dichiarate. Distinguere il controllo architetturale sull'intero sorgente dalle prove di selezione. Nessuna ricerca di moduli remoti per nome.
- Usare GitNexus prima di interventi sui simboli, avvisare per HIGH/CRITICAL, approfondire UNKNOWN. Prima di ogni commit eseguire `git diff --cached --check` e `detect_changes(scope: "all")` sul worktree giusto. Riesaminare risultati parziali o troncati e il diff effettivo. Nei blocchi di commit eseguire i controlli fra `git add` e `git commit`.
- Delegare solo inventario e prove circoscritte secondo `AGENTS.md`. Il responsabile ripete le verifiche e decide l'esito. Una sola PR Rust al termine per modifiche utili e persistenti, senza merge implicito.

## Review Focus

1. [R1](#r1) — Un comando Cargo che termina con zero test non costituisce una prova. Le suite sotto `tests/support` hanno un target e feature documentati.
2. [R2](#r2) — Core senza code esclude lo scheduler dal binario. Ciascuna coda attiva la libreria una volta e solo la propria strategia.
3. [R2](#r2) — Le due code eseguono ciascuna test API, server e CLI. Un modulo omesso o malformato fuori selezione non blocca il core.
4. [R3](#r3) — Switch concorrente con claim, retry, timeout o superamento del limite conserva ticket, lease e singolarità dell'esito.
5. [R4](#r4) — HTTP espone esattamente le strategie disponibili. Cambio valido, revisione obsoleta e configurazione invalida producono gli esiti attesi senza modificare l'ammissione.

---

## Mappa dei file e responsabilità

| Percorso | Proprietà e intervento |
| --- | --- |
| `platform/core/scheduler/{Cargo.toml,src/lib.rs,src/engine.rs,src/pending_work.rs,src/worker.rs}` | Libreria esistente. Verificare grafo, stato e lifecycle. |
| `platform/core/{core-api,execution-runtime}/Cargo.toml` | Contratti e runtime condivisi. Verificare direzione delle dipendenze. |
| `platform/core/scheduler/tests/` (T) | `pending_work.rs` e `pending_work_root_review.rs` sono target diretti. `support/` contiene prove incluse dall'host. |
| `crates/control-plane/` (H) | `Cargo.toml`, `src/lib.rs`, `src/modules/execution_runtime/{scheduler_engine,scheduler_worker,queue}.rs`, `src/core/invocation/invocation.rs` e `tests/support/invocation_review.rs` collegano componenti e prove. |
| `platform/modules/{async-queue,sync-queue}/` (Q) | `src/strategy.rs`, `api/mod.rs`, `cli/mod.rs`, `tests/{api,server,cli}.rs` e `tests/http/queue.rs` rimangono nel rispettivo modulo. |
| `scripts/test-recipe-isolation.py`, `scripts/check_selected_crates.py`, `scripts/check_architecture.sh` | Eseguire i controlli esistenti, incluse fixture negative, senza duplicarli. |
| `docs/architecture/selected-modules.md` (A) | Aggiornare le istruzioni per distinguere test diretti, dell'host e della composizione. |
| `docs/testing/java-test-port/runtime-scheduler.md` (B) e `docs/testing/java-test-port/scheduler-http-composition.md` (C) | Aggiornare le matrici esistenti con target riproducibili, risultati e limiti. Conservare lo storico. |

R1 precede R2 e R3. R4 riunisce i risultati e utilizza J4 per il confronto finale. Nessuna dipendenza da Java per eseguire i test Rust.

<a id="r1"></a>
### Task 1: Verificare la scoperta dei test

**Files:** T, `H/src/lib.rs`, `H/src/modules/execution_runtime/queue.rs`, `H/src/core/invocation/invocation.rs`, `H/tests/support/invocation_review.rs`. Aggiornare A.

**Interfaces:** `cargo test -p nanofaas-scheduler` esegue i target del crate. `cargo test -p nanofaas-control-plane --lib` compila le suite private in funzione delle feature.

- [ ] **Step 1: Preparare la sessione.** Eseguire dalla radice con Bash. Ripetere l'inizializzazione in ogni nuova sessione, usando una directory di evidenze per il singolo SHA. Se una dipendenza manca, preparare la cache con `cargo fetch --locked` e il manifest interessato prima di riprovare offline.

```sh
set -euo pipefail
if test -f .local/toolchain-env.sh; then source .local/toolchain-env.sh; fi
git rev-parse HEAD
rustc -Vv
cargo -V
python3 --version
E="target/scheduler-parity/$(git rev-parse --short HEAD)"
mkdir -p "$E"
export CARGO_NET_OFFLINE=true
host=(cargo test --locked --offline -p nanofaas-control-plane --no-default-features)
both=async-queue,sync-queue
```

- [ ] **Step 2: Dimostrare il falso positivo.** Eseguire il filtro del worker nel solo crate. Attesi zero casi corrispondenti. L'assenza del nome non deve essere confusa con un errore di compilazione.

```sh
cargo test --locked --offline -p nanofaas-scheduler -- --list > "$E/direct.list"
grep -F 'claim_still_consumes_its_queue_reservation: test' "$E/direct.list"
if grep -Fq 'enqueue_wakes_an_empty_worker_loop: test' "$E/direct.list"; then exit 1; fi
```

- [ ] **Step 3: Provare i target corretti.** Verificare la scoperta e l'esecuzione effettiva. Ogni comando di test dovrà terminare con codice 0. Conservare l'output standard, senza accettare righe `ignored` come successi.

```sh
cargo test --locked --offline -p nanofaas-scheduler --test pending_work --test pending_work_root_review -- --format pretty | tee "$E/direct.log"
grep -F 'claim_still_consumes_its_queue_reservation ... ok' "$E/direct.log"
"${host[@]}" --features "$both" --lib -- --list > "$E/host.list"
for test in enqueue_wakes_an_empty_worker_loop switching_both_directions_preserves_ready_delayed_and_equal_deadline_order seeded_scheduler_model_keeps_retries_and_terminal_outcomes_consistent
do
  grep -F "$test: test" "$E/host.list"
done
```

- [ ] **Step 4: Documentare in A la catena di inclusione.** Riportare `T/support/scheduler_{engine,worker,switch}.rs`, le tre varianti `_root_review.rs` e `scheduler_index_policy.rs` tramite `H/src/lib.rs`. Aggiungere `async_queue_root_review.rs` via `queue.rs` e `queued_attempt_model.rs` via `invocation_review.rs`. Per ciascuna suite identificare almeno un nome completo in `host.list` e annotare le condizioni `cfg` effettive. In R3 confermarne il successo. Nessuno spostamento dei test per il solo fatto che li compila l'host.
- [ ] **Step 5: Commit dopo i controlli globali.**

```sh
git add docs/architecture/selected-modules.md docs/superpowers/plans/2026-12-13-rust-scheduler-parity.md
git commit -m "Document scheduler test ownership and Cargo targets"
```

<a id="r2"></a>
### Task 2: Verificare dipendenze e test delle code selezionate

**Files:** `H/Cargo.toml`, `platform/core/scheduler/Cargo.toml`, Q, i tre script nella mappa. Aggiornare A con la matrice di composizione.

**Interfaces:** `async-queue` registra `per-function`, `sync-queue` registra `shared-queue`. Entrambe attivano `dep:nanofaas-scheduler` nell'host. `xtask build --verify` verifica il pacchetto composto.

- [ ] **Step 1: Eseguire le prove negative esistenti.** `python3 scripts/test-recipe-isolation.py` deve rifiutare selezioni di moduli mancanti e difetti di quelli selezionati, accettare il core con modulo non selezionato malformato e verificare la presenza dello scheduler nel grafo tramite `cargo tree`. Verificare nei log quale mutazione è stata rifiutata. `sh scripts/check_architecture.sh` è il controllo separato del repository completo.
- [ ] **Step 2: Controllare il grafo.** Eseguire `cargo tree --locked --offline -p nanofaas-scheduler --edges normal,build --depth 1`. Attesi `nanofaas-core-api`, `nanofaas-execution-runtime` e `tokio`. Escludere dipendenze del motore da host o moduli. Controllare il grafo del control plane nei quattro profili di R2. Una sola identità Cargo dello scheduler quando attivo, nessuna nel core, anche se il crate appartiene al workspace.
- [ ] **Step 3: Verificare le tre superfici delle due code con i lockfile locali.** Ogni target deve avere almeno un successo reale. Riprovare il server senza `--features server` in un controllo negativo e accertarsi che il controllo sui successi rifiuti lo zero.

```sh
for q in async-queue sync-queue
do
  run=(cargo test --manifest-path "platform/modules/$q/Cargo.toml" --locked --offline --no-default-features)
  "${run[@]}" --test api -- --format pretty | tee "$E/$q-api.log"
  "${run[@]}" --features server --test server -- --format pretty | tee "$E/$q-server.log"
  "${run[@]}" --features cli --test cli -- --format pretty | tee "$E/$q-cli.log"
  for part in api server cli
  do
    grep -Eq '^test result: ok\. [1-9][0-9]* passed' "$E/$q-$part.log"
  done
  grep -F 'registered_strategy_preserves_order_and_rejects_duplicate_tickets ... ok' "$E/$q-server.log"
done
```

- [ ] **Step 4: Verificare ogni ricetta.** Registrare in A l'insieme atteso delle strategie per ciascun comando e la distinzione tra test di crate e di pacchetto. Nel core nessuno scheduler attivo. Con entrambe le code il motore è condiviso. I controlli generali delle fixture esterne esistenti rimangono invariati.

```sh
build=(cargo run --locked --offline -p xtask -- build --verify --profile dev)
"${build[@]}" --preset core --output "$E/core"
for selected in async-queue sync-queue "$both"
do
  "${build[@]}" --modules "$selected" --output "$E/$selected"
done
```

- [ ] **Step 5: Commit dopo i controlli globali.**

```sh
git add docs/architecture/selected-modules.md
git commit -m "Record scheduler activation for selected queue recipes"
```

<a id="r3"></a>
### Task 3: Confrontare le garanzie di esecuzione

**Files:** `T/support/{scheduler_engine,scheduler_worker,scheduler_switch,scheduler_index_policy,queued_attempt_model}.rs`, le varianti di revisione censite in R1 e B.

**Interfaces:** `SchedulingIndex` stabilisce l'ordine. Il motore conserva le prenotazioni. Il worker risponde agli eventi. Il coordinatore arbitra tentativi ed esiti. Confrontare gli effetti osservabili e l'ordine degli eventi.

- [ ] **Step 1: Validare il controllo negativo.** Eseguire `cargo test --locked --offline -p nanofaas-control-plane --no-default-features --lib -- --list`. La prova `switching_both_directions_preserves_ready_delayed_and_equal_deadline_order` deve essere assente. Con entrambe le code deve essere eseguita.
- [ ] **Step 2: Eseguire l'intero target host.** Usare la sessione R1. Per ogni suite censita verificare che almeno un caso risulti effettivamente `ok`. Controllare anche il modello dei retry che non ha il prefisso del modulo scheduler.

```sh
"${host[@]}" --features "$both" --lib -- --format pretty | tee "$E/host.log"
for test in enqueue_wakes_an_empty_worker_loop \
  held_capacity_release_wakes_before_the_fallback_bound \
  switching_both_directions_preserves_ready_delayed_and_equal_deadline_order \
  switch_during_acquire_returns_the_claim_to_the_new_index_once_and_releases_the_lease \
  switch_cap_boundary_allows_exactly_10000_reserved_with_a_submitting_ticket \
  switch_refuses_10001_reserved_and_the_old_strategy_still_dispatches \
  switch_timeout_leaves_the_old_strategy_and_queue_whole \
  enqueue_and_expiry_racing_a_switch_keep_each_ticket_exactly_once \
  seeded_scheduler_model_keeps_retries_and_terminal_outcomes_consistent
do
  grep -F "$test ... ok" "$E/host.log"
done
```

- [ ] **Step 3: Riportare in B le righe P1–P3.** Associare classe e metodo Java ai nomi Rust del passo 2, con esito, profilo, SHA e livello di equivalenza. Verificare che ogni asserzione copra l'effetto dichiarato. Conservare le distinzioni già documentate sulle modalità di guasto specifiche di Java.

| ID | Riferimento Java | Verifica Rust richiesta |
| --- | --- | --- |
| P1 | `PendingWorkStoreTest`, `SchedulerConformanceTest` | Una claim conserva la prenotazione, ogni indice rifiuta duplicati e mantiene l'ordine previsto per la propria strategia. |
| P2 | `SchedulerEngineSwitchTest`, `SchedulerSwitchRaceTest` | Il cambio conserva ready e delayed. Una claim obsoleta restituisce la lease. Oltre 10 000 prenotazioni o alla scadenza del budget rimangono strategia e lavoro precedenti. |
| P3 | `SchedulerModelTest`, `CapacitySignalWakesTheEngineTest` | Risveglio, retry ed esito terminale rimangono coerenti senza doppi invii. Confrontare `held_capacity_release_wakes_before_the_fallback_bound` con `releasingADirectDispatchLeaseWakesTheEngine` separatamente dal risveglio su enqueue. |

- [ ] **Step 4: Risolvere gli scostamenti dimostrati.** Se la prova è assente, registrare esattamente lo scenario mancante in B. Se fallisce, riprodurre con nome completo e `--exact --nocapture` sul medesimo target. Distinguere errore della verifica, differenza di contratto e difetto del codice. Aprire un intervento circoscritto con test rosso prima di cambiare comportamento. Non aggiungere attese reali, duplicare lo stato o trasporre soglie di performance JVM su Rust.
- [ ] **Step 5: Commit dopo i controlli globali.**

```sh
git add docs/testing/java-test-port/runtime-scheduler.md
git commit -m "Map scheduler lifecycle and switch guarantees to Rust tests"
```

<a id="r4"></a>
### Task 4: Verificare il contratto HTTP e chiudere il confronto

**Files:** `H/tests/{runtime_config,external_contract,m3_async_queue,m3_sync_queue}.rs`, `platform/modules/runtime-config/tests/http/runtime_config.rs`, `Q/tests/http/queue.rs`. Aggiornare C.

**Interfaces:** `GET` e `PATCH /v1/admin/runtime-config/scheduler` con amministrazione abilitata. `available`, `strategy`, `expectedRevision` e `persistence` devono rispettare la composizione. Le prove HTTP usano l'host locale.

- [ ] **Step 1: Verificare le assenze.** Il core puro esercita il fixture `enqueue-without-async-queue` tramite `m1_fixture_cases_pass`. Con solo `runtime-config`, `GET /scheduler` relativo al prefisso amministrativo restituisce 404. Distinguere il caso in cui manca l'intero modulo di configurazione.

```sh
"${host[@]}" --test external_contract m1_fixture_cases_pass -- --format pretty | tee "$E/core-http.log"
grep -F 'm1_fixture_cases_pass ... ok' "$E/core-http.log"
"${host[@]}" --features runtime-config --test runtime_config scheduler_ -- --format pretty | tee "$E/no-queue.log"
grep -F 'scheduler_namespace_needs_a_built_queue ... ok' "$E/no-queue.log"
```

- [ ] **Step 2: Provare i due profili a coda singola e la composizione completa.** Per ciascuna coda il test deve trovare un'unica strategia, rispettivamente `per-function` o `shared-queue`. Con entrambe, controllare che tutti i target HTTP abbiano almeno una prova riuscita e che nessun caso richiesto sia ignorato.

```sh
for q in async-queue sync-queue
do
  "${host[@]}" --features "$q,runtime-config" --test runtime_config scheduler_ -- --format pretty | tee "$E/$q-http.log"
  grep -F 'scheduler_publishes_only_the_strategy_of_a_single_queue_artifact ... ok' "$E/$q-http.log"
done
"${host[@]}" --features "$both,runtime-config" --test runtime_config --test m3_async_queue --test m3_sync_queue -- --format pretty | tee "$E/both-http.log"
for test in scheduler_switches_both_ways_and_null_is_a_validation_failure \
  scheduler_switch_leaves_public_admission_profiles_unchanged \
  scheduler_switch_preserves_independent_sync_waiters_in_both_directions \
  scheduler_switch_preserves_async_tickets_in_both_directions \
  scheduler_switch_preserves_pending_invocation_and_dispatches_it_once
do
  grep -F "$test ... ok" "$E/both-http.log"
done
```

- [ ] **Step 3: Completare C con P4 e P5.** P4 collega `CoreOnlyApiTest` e `SchedulerCompositionTest` ai profili di disponibilità e alla risposta 501 dell'enqueue senza modulo async. P5 collega `SchedulerSwitchHttpTest`, `SchedulerSwitchInvocationEquivalenceTest` e `EngineWorkloadMetricsTest` a revisione obsoleta (409), richiesta incompleta (400), entrambe le direzioni di cambio, ammissione invariata, una sola consegna e conteggio dei pending. Verificare i valori sui due lati prima di segnare l'equivalenza.
- [ ] **Step 4: Confrontare i risultati.** Per P1–P5 riportare SHA per linguaggio, feature/ricetta, target, nome del test, conteggio effettivo, esito ed eventuale scostamento. Usare `equivalente`, `specifico della piattaforma`, `parziale` o `non verificato` con motivazione. Se J4 è in corso, mantenere aperto il confronto post-estrazione. Evitare di trasferire i conteggi della vecchia baseline alla nuova revisione.
- [ ] **Step 5: Commit dopo i controlli globali.**

```sh
git add docs/testing/java-test-port/scheduler-http-composition.md
git commit -m "Record scheduler HTTP parity by queue composition"
```

## Consegna

- [ ] Rileggere A, B e C incrociando nomi, feature e risultati con i log di quella esecuzione. Archiviare soltanto il riepilogo riproducibile, escludendo `target/`, binari, cache e percorsi privati.
- [ ] Eseguire `git diff --check origin/main...HEAD`, `git diff --stat origin/main...HEAD` e GitNexus `detect_changes(scope: "compare", base_ref: "origin/main")`. Verificare che Cargo, sorgenti e SDK siano invariati nel lavoro di audit.
- [ ] Preparare una sola PR finale con collegamento alla PR Java quando disponibile. Evidenziare le differenze residue. Dichiarare la parità limitatamente alle righe dimostrate e seguire la CI.
