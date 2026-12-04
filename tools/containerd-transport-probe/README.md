# Prova del trasporto Unix di containerd

Il test usa `containerd-client` 0.9.0 su Linux x86_64 GNU con Rust 1.100.1.
Un server HTTP/2 locale simula il protocollo gRPC di `Version`, `Containers/List`
e `Tasks/Get` su un socket Unix. Il test verifica il namespace su ogni
richiesta e correla l'ID del container con il task richiesto. `NotFound`
indica un task assente. `Unavailable` interrompe la lettura dell'inventario.
Il server in prova rappresenta tre namespace. Non serve un daemon.
[Client upstream](https://docs.rs/containerd-client/latest/containerd_client/)

La prova ha un workspace e un lockfile propri. Serve `protoc` durante la
compilazione. La verifica ha usato Protobuf 33.1 dal pacchetto Linux x86_64
`com.google.protobuf:protoc:4.33.1` con SHA-256
`20f95fb179a32e5a721cc2b647a3cb43cd56b748dd1dd01b8cfbf88b4dd08a7a`.
[Requisito di build upstream](https://github.com/containerd/rust-extensions/blob/main/README.md)

```sh
export PROTOC=/percorso/assoluto/protoc
cargo test --locked --offline --manifest-path tools/containerd-transport-probe/Cargo.toml
cargo clippy --locked --offline --manifest-path tools/containerd-transport-probe/Cargo.toml \
  --all-targets -- -D warnings
cargo build --locked --offline --manifest-path tools/containerd-transport-probe/Cargo.toml \
  --release --config 'profile.release.strip="symbols"'
```

L'eseguibile di prova occupa 2.035.240 byte (1,94 MiB) con i simboli rimossi.
Il valore misura il solo eseguibile di lettura, che include Tokio e il
trasporto gRPC. Il costo del provider completo resta da misurare.

| Dipendenze esterne risolte | Core | Prova | In comune | Solo nella prova |
| --- | ---: | ---: | ---: | ---: |
| `normal` | 100 | 59 | 38 | 21 |
| `normal,build` | 108 | 81 | 41 | 40 |

I conteggi usano coppie distinte di nome e versione per gli alberi `cargo tree`
risolti separatamente sul toolchain fissato. Le dipendenze `dev` sono escluse.
La differenza include eventuali versioni risolte diversamente e non misura il
numero di pacchetti che verrebbe aggiunto dopo l'unione dei grafi.

```sh
cargo tree --locked --offline --no-default-features -p nanofaas-control-plane \
  --prefix none --format '{p}' -e normal,build
cargo tree --locked --offline --manifest-path tools/containerd-transport-probe/Cargo.toml \
  --prefix none --format '{p}' -e normal,build
```

Il prossimo incremento del provider deve verificare l'identità salvata
prima di interrogare o rimuovere risorse. Creazione, avvio, CNI, snapshot e
pulizia dopo un riavvio restano contratti da verificare separatamente.
[Piano del provider](../../docs/superpowers/plans/2026-12-04-local-container-providers.md#rootless-containerd-acceptance)
