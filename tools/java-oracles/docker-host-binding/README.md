# Binding delle porte Docker

Il probe esercita l’espressione del ramo host di `DockerJavaContainerRuntimeAdapter`
al commit `8a681ff4` con docker-java 3.7.1. La porta raggiunta dal control plane
ha normalmente un indirizzo `127.0.0.1`. Il client Java lascia `HostIp` non
impostato nella richiesta di pubblicazione. [Issue Java #309](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/309)

Usare Java 25, Python 3 e un classpath con `docker-java-api-3.7.1.jar`,
`jackson-annotations-2.21.jar` e `slf4j-api-2.0.20.jar`. Il digest SHA-256
del JAR Docker è `dad153d484b1f4ef009e2fdbad27e07aeb3191122da52b8985507ac504300081`.

```sh
python3 tools/java-oracles/docker-host-binding/run.py "$JAVA_REPO" '/path/to/jars/*'
```

```text
hostIp=null hostPort=18080
```

La prova Java costruisce il binding con la libreria originale. Nel test Rust,
un processo control plane usa un Engine simulato su socket Unix. Il runtime
di prova risponde via HTTP sulla porta pubblicata. I due scenari coprono
funzioni ordinarie e one-shot, con ripristino dal catalogo e rimozione per ID.
Un bind più ampio o un indirizzo sconosciuto impedisce l’adozione, mantenendo
la possibilità di cancellare la replica riconosciuta per ID.

DeepSeek via Claude Code `--effort xhigh` ha preparato le modifiche al
trasporto e le relative fixture. Il diff consegnato ha SHA-256
`b423f2ac79a31328a6f2779d2f1fe7bbf4d8a102ecb172efe1001de66c369adf`.
La revisione ha riusato la formattazione standard di `SocketAddr`, ha imposto
una porta non nulla e ha rifiutato il ripristino quando l’Engine riporta un
binding aggiuntivo per la stessa porta del container. Il profilo usa le
dipendenze Cargo già presenti.

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features container-deployment-provider --test catalog_restart \
  binary_docker_publishes_and_restores_a_loopback
```
