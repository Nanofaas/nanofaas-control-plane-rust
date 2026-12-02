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
