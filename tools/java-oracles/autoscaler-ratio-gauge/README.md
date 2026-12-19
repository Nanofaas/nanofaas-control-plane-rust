# Gauge del rapporto dell’autoscaler Java

Il target `0.0000004` e un campione di `1.0` danno un rapporto di 2.500.000.
`function_scaling_ratio_milli` dovrebbe riportare 2.500.000.000. La conversione
Java a `int` produce −1.794.967.296. [Issue Java #330](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/330)

La prova estrae le espressioni originali del calcolo e della conversione dal
commit indicato nello script. Usa un record minimo per eseguirle senza avviare
Spring o Micrometer. Con JDK 25 e Python 3 nel `PATH`, dalla radice Rust:

```sh
sh tools/java-oracles/autoscaler-ratio-gauge/run.sh "$JAVA_REPO"
```
