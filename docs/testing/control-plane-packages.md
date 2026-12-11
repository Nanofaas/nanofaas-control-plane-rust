# Allineamento dei contratti dei moduli con Java

Rust parte da `1bb8dba00e983098c92908396b6f0cb4392c669f`.
Il riferimento strutturale Java è `2ecd0e8ae298569347a18b292f0db3a0d473e7f0`
con il plugin Gradle `0.1.5`. Il riferimento per l'interoperabilità warm
sarà quello della [issue Java #371](https://github.com/Nanofaas/nanofaas/issues/371).

## Composizione

`tests/composition/source.json` registra percorso upstream e SHA-256 per
ognuno dei 13 descrittori copiati byte per byte con `git show`. I tre provider
mantengono gli ID precedenti dopo lo spostamento delle directory Java.

`forecasting` è predefinito. `offload` dichiara `forecasting` e
`p2p-discovery` come requisiti deboli. `sync-queue` dichiara `runtime-config`
come requisito debole. Il requisito forte `concurrency-control → forecasting`
ora coincide con Java. Le selezioni esplicite di xtask richiedono un elenco
completo, mentre Cargo espande le feature e il build script verifica il set
effettivo. Il preset Rust `core` è vuoto.

`./gradlew -q :control-plane:printSelectedControlPlaneModules` sulla revisione
Java e `cargo run --locked -p xtask -- modules validate --preset java-default`
risolvono gli stessi nove ID: async-queue, autoscaler, build-metadata,
concurrency-control, forecasting, k8s-deployment-provider, offload,
runtime-config e sync-queue. `cargo test --locked --offline -p xtask` passa su
macOS ARM64. I manifest degli altri oracoli continuano a identificare le
revisioni da cui derivano le loro fixture.
