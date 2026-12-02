# M2 Task 5c2b — capacità separata per management

Accettata il 2026-12-02. Codex ha riprodotto e corretto il difetto: API e
management condividevano un unico semaforo, quindi connessioni API ferme sul
corpo impedivano anche i health check.

Il listener API conserva il limite `Config.max_connections` (default 1024).
Management ha otto posti dedicati, finiti e indipendenti. Il massimo delle
connessioni servite diventa quindi limite API + 8; non è il limite canonico
del pool HTTP **in uscita**. Gli otto posti sono una scelta interna
provvisoria del port, non una proprietà Java simulata. I socket eccedenti
vengono chiusi subito, senza coda. Nessuna nuova dipendenza o route.

I due test TCP erano RED con reset della connessione e ora passano: con un
solo posto API occupato e corpo incompleto, health risponde 200 e un secondo
socket API viene chiuso; con otto connessioni management persistenti, la nona
viene chiusa e API continua a rispondere. Un handshake `100 Continue` prova
che il posto API è realmente occupato prima di interrogare management.

Verifiche locali: 28 test mirati (capacità, lifecycle e osservabilità),
**453 test workspace passati**, zero fallimenti e due normali ignorati CLI;
fmt e clippy passati. Una prova con il binario reale e 1.024 connessioni API
conferma health 200 prima, durante e dopo la saturazione; il vecchio binario
restituiva un reset durante la saturazione. Entrambi i processi terminano con
exit 0. Le integrazioni SDK/CLI/TLS dell'incremento precedente non sono state
ripetute per questa modifica; i 262 hash SDK restano invariati.

La prova successiva usa il binario SHA-256
`6a21aba9e6673abbabeb87ca851042dcff1fe26656244956ef903129b706641f`.
Log locali: `.local/m2-task5c2b-*.txt`,
`.local/management-capacity-{precheck,after}.json`; regressioni riproducibili
in `crates/control-plane/tests/management_capacity_review.rs`.

Questo isola l'ammissione delle connessioni, non garantisce disponibilità sotto
qualunque saturazione di CPU o memoria. I buffer di ingresso e il budget
aggregato restano aperti; M2 non è completa.


## Limite API configurabile — Task 5c2d

Accettato il 2026-12-02. `--max-api-connections N` (anche `=N`) espone il
limite API già esistente, con default 1.024 invariato e ultima occorrenza CLI
valida prevalente. È un flag Rust, non un alias del limite canonico del client
HTTP in uscita. Nessuna nuova variabile d’ambiente o dipendenza.

La configurazione rifiuta zero, valori malformati/overflow e valori oltre
`tokio::sync::Semaphore::MAX_PERMITS` prima di aprire porte; anche la Config
programmatica valida il limite nativo. Gli otto posti management sono separati.
La prova col processo reale e limite uno mantiene una richiesta incompleta,
verifica la chiusura del socket API eccedente, health 200 e il riuso del posto
dopo la chiusura della prima connessione.

Due nuovi test sono stati RED perché il flag non esisteva e sono ora GREEN.
Passano 24 test mirati, fmt/clippy/inventario e il giro workspace finale:
**480 passati, zero fallimenti, due normali CLI ignorati**. I 262 hash SDK
sono invariati; CLI/TLS/SDK completi di Task 5b4 non sono stati ripetuti per
questo flag. Un primo giro workspace aveva un timeout di readiness nel test
di riavvio LOCAL già esistente: il test isolato e l’intero giro successivo
passano senza modifiche. Causa non identificata, non dichiarata corretta.
Log `.local/m2-task5c2d-*.txt`; regressioni in `tests/api_connection_limit.rs`
della crate control-plane.

Un esempio esplicito edge è nel README: 16 connessioni API e corpi JSON fino
a 64 KiB. È una scelta di capacità, non una certificazione del footprint né
un budget aggregato di tutti i buffer.
