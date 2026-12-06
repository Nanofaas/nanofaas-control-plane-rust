# M2 Task 5c2c — allocazione del buffer di ingresso

Accettata dopo verifica indipendente il 2026-12-02. L'incremento
riguarda solo `read_limited_body` in `crates/control-plane/src/api.rs`: non
tocca il proprietario canonico dell'input, i default di funzione, il pool in
uscita, la coda o la proposta di validazione pendente.

## Modifica

- Il `Vec` raccolto parte vuoto e viene allocato solo quando arriva un frame con
  byte reali; un corpo vuoto o frame a lunghezza zero lasciano capacità zero.
- La crescita resta geometrica, ma la capacità **richiesta** è limitata dal
  limite di ingresso configurato. Il calcolo usa il doppio della capacità
  corrente, il minimo con il limite e il massimo con i byte necessari;
  `reserve_exact` fissa la capacità richiesta e il successivo
  `extend_from_slice` non può quindi innescare la crescita automatica di `Vec` oltre il limite.
- Quando il corpo supera il limite, il buffer parziale viene sostituito con un
  nuovo `Vec` prima di attendere il frame successivo. Durante il drenaggio resta
  solo il contatore dei byte.
- Restano invariati il precheck del `Content-Length` dichiarato, la precedenza
  dell'errore di trasporto (`Malformed`), il tetto di drenaggio, l'ammissione
  rate e tutte le risposte HTTP. Non si prealloca il `Content-Length` completo
  e non si introduce una classe di buffer, un allocatore custom o `unsafe`.

## Test mirati

Sei test unitari in `api::tests`, con un body di test minimale composto da frame:

- contenuto e lunghezza preservati attraverso più frame, incluso il limite
  esatto di 64 byte;
- nessuna allocazione prima dei dati (corpo vuoto e frame vuoti, capacità 0);
- limiti non potenza di due: frame 600+400 e 999+1 con limite 1.000, e 65 frame
  da un byte con limite 65. Sul codice precedente il primo caso richiedeva
  1.200 byte e il test era RED; ora la capacità richiesta non supera il limite;
- corpo oltre il limite drenato fino a EOF, con conteggio dei poll che prova il
  drenaggio;
- tetto di drenaggio: la lettura si arresta dopo il frame che supera il tetto;
- precheck del `Content-Length` dichiarato senza leggere il body;
- precedenza `Malformed` dopo un frame già oltre il limite.

Il test di capacità è stato eseguito RED prima della correzione
(`requested capacity 1200 exceeds the limit for [600, 400]`) e GREEN dopo.

## Verifiche eseguite

- Test mirati: 6 passati.
- `lifecycle_capacity::s4_ingress_limit_boundaries_and_connection_reuse`:
  passato (limite esatto, 413 dichiarato e chunked, riuso della connessione
  dopo il drenaggio, rifiuti ripetuti).
- `rate_limit`: 8 passati.
- Workspace: **470 test passati**, zero fallimenti, due normali test CLI reali
  ignorati (richiedono il binario compilato).
- `cargo fmt --all --check` e
  `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`:
  puliti.

Comandi di riproduzione:

```bash
cargo test -p nanofaas-control-plane --lib api::tests::read_limited_body --locked --offline
cargo test -p nanofaas-control-plane --test lifecycle_capacity s4_ingress --locked --offline
cargo test -p nanofaas-control-plane --test rate_limit --locked --offline
cargo test --workspace --locked --offline
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
```

## Limiti

La correzione limita la capacità **richiesta** dal `Vec`; l'allocatore può
riservare più memoria fisica e non si certifica alcun limite RSS. Non è un
budget aggregato della memoria di ingresso concorrente: più richieste possono
ancora sommare i propri buffer entro i rispettivi limiti. Il rilascio del buffer
parziale prima del frame successivo è una garanzia strutturale del codice;
osservarlo a runtime richiederebbe strumentazione dell'allocatore solo per il
test, che non è stata aggiunta.

Le misure indipendenti sono riportate sotto. Nessuna nuova dipendenza, flag
di configurazione, codice di stato o policy di ammissione aggregata è stata
introdotta. M2 resta aperta.


## Verifica indipendente e misura

Codex ha verificato 470 test workspace (zero fallimenti, due CLI normalmente
ignorati), entrambi i test CLI reali, tre casi TLS, tre casi SDK Rust, tre casi
SDK Python con callback/retry/idempotenza e quattro test con metadata. Fmt,
clippy e inventario dei contratti passano; i 262 hash SDK sono invariati. Gli
hash dei sorgenti testati sono stati ricontrollati prima dell'accettazione.
La revisione del RED dell'agente conferma il difetto di capacità 1.200 > 1.000;
lo stesso run conteneva anche un errore nella fixture JSON, corretto separatamente.

Il [diagnostico riproducibile](../../scripts/check_ingress_memory_local.py)
ha tenuto aperti 32 corpi incompleti sui binari debug congelati prima e dopo.
La [registrazione completa](ingress-buffer-diagnostic.json) include hash di
script/binari, parametri, RSS e contatori.

| Limite per corpo | RSS con connessioni aperte, prima | Dopo |
|---|---:|---:|
| 1 MiB | 62,12 MiB | 62,38 MiB |
| 600.000 byte | 47,12 MiB | 46,77 MiB |

Questi singoli run **non dimostrano una riduzione RSS**. La correzione elimina
la richiesta di capacità oltre il limite, ma questa misura include anche
buffer di rete, allocazioni transitorie e comportamento dell'allocatore. In
tutti i run health resta 200, i contatori di esecuzioni/input/waiter restano
zero e il processo termina con exit 0. Dopo la chiusura dei socket l'RSS torna
tra 13,93 e 14,89 MiB. Il caso conferma che il budget canonico non comprende
i corpi ancora in ricezione: il budget aggregato resta da affrontare.

```bash
python3 scripts/check_ingress_memory_local.py --binary PATH_TO_FROZEN_CORE \
  --report FRESH_REPORT.json --source-ref SOURCE_COMMIT
# Ripetere con --body-bytes 600000 per il secondo caso.
```

### Ripetizione sul core release `16f5105`

Lo stesso diagnostico, con 32 richieste incomplete da 1.048.575 byte ciascuna,
ha misurato RSS di 5.267.456 byte prima delle richieste, 56.594.432 byte
con tutti i socket aperti e 6.352.896 byte dopo la chiusura. Health ha
restituito 200 in tutte e tre le fasi. I contatori di esecuzioni,
prenotazioni, input canonico e waiter sono rimasti a zero. Il processo è
terminato con codice 0.

Il binario release Linux x86-64, assemblato con `recipes/core.yaml`, pesa
7.592.328 byte e ha SHA-256
`3b9c5d056c3c96c28cf534b5eaa05a46f83a8efa45264a28096f09e092aa91d9`.
La prova misura il costo dei corpi incompleti con questi parametri. Il
limite aggregato sotto altri carichi resta da valutare.
