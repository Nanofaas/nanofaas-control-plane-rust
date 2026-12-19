# Overflow delle durate di risveglio Java

Il record Java dei parametri accetta `PT2562048H` sia per il timeout sia per
l'intervallo. Quando il codice calcola una scadenza o programma la prossima
lettura, la conversione in nanosecondi genera `ArithmeticException`.
[Issue #329](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/329).

La prova usa il record Java originale e le due espressioni estratte dal commit
`8a681ff4a83badd28f8350f68f227737e8cb5ce8`. Usa un orologio fisso. Verifica
anche il timeout predefinito e il polling limitato al tempo residuo. Esegue
le espressioni su JDK senza avviare Spring o un provider.

```sh
sh tools/java-oracles/wake-up-duration-overflow/run.sh /path/to/nanofaas
```

Rust valida entrambe le durate prima di accettare invocazioni. Il massimo
rappresentabile con `Duration.toNanos()` in Java, `9223372036854775807ns`, è
valido. Il polling usa la minore tra la durata configurata e il tempo residuo.
