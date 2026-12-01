# D12 — Charset delle risposte testuali

**Stato: approvata dall’utente e implementazione Task 5b2 accettata da Codex il 2026-12-01.** Non modifica D10: i nomi
degli header JSON restano minuscoli e i valori restano invariati. Riguarda solo
la decodifica del corpo `text/plain` restituito da un endpoint EXTERNAL.

## Decisione approvata

Supportare nel core UTF-8 (anche quando il charset è omesso), US-ASCII,
ISO-8859-1, UTF-16, UTF-16LE, UTF-16BE e windows-1252, con gli alias della
baseline Java per questi sette charset. Preservare per questi charset le
regole osservate di Java/Netty, inclusi BOM e sostituzione delle sequenze non
valide. Per gli altri charset dichiarati restituire un errore esplicito
`EXTERNAL_ERROR` (HTTP 502), soggetto alla normale policy di retry; nessun
fallback silenzioso a UTF-8, nessun risultato testuale corrotto.

È uno scostamento materiale: il JDK esaminato offre 173 charset, fra cui IBM437,
mentre questa proposta ne supporta sette. Una funzione che restituisce, per
esempio, `text/plain; charset=IBM437` funzionerebbe su Java e riceverebbe un
errore sul core Rust. Gli SDK non cambiano. La proposta non limita i payload
binari trasportati come base64 e non cambia la decodifica JSON esistente.

Motivo: implementare e mantenere una replica completa dei decoder estesi del
JDK non è il compito del control plane edge. La selezione è dichiarata; nuovi
charset possono essere aggiunti quando un consumer concreto li richiede.
Non è una conclusione ricavata da un limite arbitrario di MiB e non si presume
un risparmio di memoria non misurato.

Alternativa: conservare come requisito tutti i charset della baseline Java.
Richiede una scelta di libreria, adattamenti e una matrice differenziale molto
più ampia prima di chiudere il contratto. Una libreria web standard non è un
sostituto diretto: [encoding_rs](https://docs.rs/encoding_rs/latest/encoding_rs/)
segue WHATWG, dove ISO-8859-1 è associato a windows-1252 e UTF-32 non è supportato.
Il decoder Rust è implementato senza nuove dipendenze; si veda la [verifica indipendente](../testing/text-charset-progress.md).

## Prova locale già eseguita

JDK Temurin 25.0.5.1+2 isolato nella directory degli strumenti del progetto;
Spring 7.1.0 e Netty 4.2.20.Final corrispondono al BOM Spring Boot 4.2.0 della
baseline. Le fonti di StringDecoder e NettyDataBuffer conducono alla chiamata
`ByteBuf.toString(Charset)`. Il probe ha eseguito questa chiamata reale e anche
`new String(bytes, charset)`; non è un avvio completo della piattaforma Java.
Archivio JDK verificato SHA-256:
`760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0`.
JAR Maven ufficiali, hash e probe completi sono conservati in
`.local/java-probes/`; nessuna modifica al repository Java o agli SDK.

Risultati in punti di codice Unicode esadecimali:

```text
case	charset	hex	jdk_codepoints	netty_codepoints
latin1-control	ISO-8859-1	636166e980	0063,0061,0066,00e9,0080	0063,0061,0066,00e9,0080
ascii-high	US-ASCII	4180ff42	0041,fffd,fffd,0042	0041,0080,00ff,0042
windows1252	windows-1252	8081e9	20ac,fffd,00e9	20ac,fffd,00e9
utf8-invalid	UTF-8	61ff62	0061,fffd,0062	0061,fffd,0062
utf8-surrogate	UTF-8	eda080	fffd	fffd
utf8-short	UTF-8	e282	fffd	fffd
utf8-overlong	UTF-8	f0808041	fffd,fffd,fffd,0041	fffd,fffd,fffd,0041
utf8-bom	UTF-8	efbbbf41	feff,0041	feff,0041
utf16le-bom	UTF-16LE	fffe4100	feff,0041	feff,0041
utf16-auto-bom	UTF-16	fffe4100	0041	0041
utf16be-unpaired	UTF-16BE	0041d8000042	0041,fffd	0041,fffd
ibm437	IBM437	82db	00e9,2588	00e9,2588
availableCharsets=173
```

La distinzione US-ASCII è effettiva: il percorso veloce Netty interpreta i byte
alti come Latin-1, mentre il costruttore JDK con US-ASCII produce U+FFFD. In
ISO-8859-1 il byte 80 diventa U+0080, non il simbolo euro di windows-1252. Il BOM
UTF-16LE esplicito resta nell'output; quello di UTF-16 automatico viene consumato.
Sono casi da preservare nell’implementazione approvata.

## Criteri di accettazione

- Corpus differenziale locale con la stessa versione Netty, tutti i byte singoli
  per i charset a un byte e casi di BOM/sequenze Unicode malformate.
- Invocazioni HTTP reali, nessuna modifica alle fixture Java originali.
- Errore esplicito per charset fuori dalla selezione, documentato in OpenAPI e
  nel registro delle differenze di compatibilità.
- Misura del binario completo M2 e del consumo di memoria; questo documento non
  contiene una promessa di footprint.

Il corpus differenziale generato contiene **4.503 casi** ed è versionato in
`tests/contracts/text-charsets.json`. Generatore e provenienza sono in
`tools/java-oracles/`; non sono dipendenze del prodotto Rust. Il corpus è un
oracolo eseguito, confrontato con il decoder Rust: tutti i 4.503 casi passano nella verifica indipendente.
