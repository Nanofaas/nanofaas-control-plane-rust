# Misura release del provider Docker Engine

L'artefatto `artifacts/m4-docker-release-f4fa3c3` è stato costruito con `xtask`
dal commit `f4fa3c37cab6b01472dd403b5728fc4fca857934` su Linux x86_64 GNU,
con Rust 1.100.1. Il binario pesa **9.550.240 byte (9,11 MiB)** e ha SHA-256
`a3c11be00e9e51fe32ec2e8b35eb57073aa7d0509c212be8fea65fc22adf9d27`.
Il manifest indica rustls e il solo modulo `container-deployment-provider`.
Sono stati confrontati l'hash del binario, quello del lockfile, la revisione e
i moduli richiesti ed effettivi. Gli artefatti Cargo elencati nel manifest
non contengono pacchetti Kubernetes.

| Misura del processo control plane | KiB |
| --- | ---: |
| RSS massimo campionato a riposo | 9.180 |
| RSS massimo campionato durante le invocazioni | 9.188 |
| Picco del kernel dopo le invocazioni | 9.188 |

Il test usa il catalogo persistente, un Engine simulato su socket Unix e
un runtime HTTP locale. Dopo il riavvio del control plane e un'invocazione di
riscaldamento, campiona `/proc/<pid>/status` per un secondo a riposo e dopo
ciascuna delle 20 invocazioni seriali a intervalli di 100 ms. Verifica che il
runtime risponda con i due byte previsti. La misura riguarda il control plane
nel carico breve descritto. L'Engine, il runtime e i container hanno risorse
separate. I test sullo stesso artefatto verificano anche il riavvio dopo un
aggiornamento Docker parziale, il retry del PATCH e la cancellazione.

Per ripetere la composizione e la prova, usare i
[comandi locali del profilo Docker](../superpowers/plans/2026-12-04-local-container-providers.md).
Impostare `NANOFAAS_MEASURE_DOCKER_BINARY` sul percorso assoluto dell'artefatto
prodotto da `xtask` ed eseguire le prove in namespace Linux con `--nocapture`.

## Release con il rilascio one-shot

`xtask` ha assemblato `artifacts/m4-docker-one-shot-d7fa431` dal commit
`d7fa431fbd70395a472dc973f9a14acfb9f799a9`. Il binario pesa **9.593.536 byte
(9,15 MiB)** e ha SHA-256
`76b16ad4410a5a0a5d77e5e7af8ac7e3e398ad2d77eb795f8b4be7e1de0cc68d`.
Il manifest, la selezione del solo provider Docker e gli hash sono stati
verificati. Tutte e tre le prove Docker hanno usato questo artefatto.

| Carico sul control plane | Picco RSS del kernel (KiB) |
| --- | ---: |
| One-shot con callback anticipata, risposta sospesa e riuso dello slot | 9.128 |
| Ripristino ordinario e 20 invocazioni seriali | 9.352 |

La prova one-shot usa una singola funzione su rete nominata e l'Engine simulato.
Il picco copre registrazione, callback, conferma del rilascio, nuova invocazione
e cancellazione. Le due righe descrivono scenari diversi e non costituiscono
un confronto prestazionale fra modalità.

## Prova locale con Docker Engine reale

Su Linux x86_64, la prova ha usato Docker Engine Debian 20.10.24 con
API 1.41, un daemon effimero in namespace utente, mount, rete e PID
privati e un binario debug con il solo provider container locale.
Il control plane e il runtime HTTP sintetico erano nella stessa rete
Docker. Non sono stati pubblicati servizi sull’host né scaricate immagini.

Usa un socket Docker Unix su un daemon di test e un binario Linux con
`container-deployment-provider`. La prova importa le immagini dal
filesystem locale, crea una rete dedicata e rimuove le risorse che ha
creato. Il processo di test deve raggiungere gli indirizzi del bridge
Docker. Servono Rust, la CLI Docker, `curl` e la toolchain GNU locale.

```sh
cargo build --locked --offline --no-default-features \
  --features container-deployment-provider -p nanofaas-control-plane
sh scripts/test-docker-native.sh /percorso/docker.sock target/debug/nanofaas-control-plane
```

Per ripetere lo stesso scenario con la CLI Docker effettiva, usa un daemon
di test con bridge predefinito e supporto alla pubblicazione su loopback.
Il control plane gira nello stesso namespace di rete del daemon e usa
le porte locali 28080 e 28081. Il percorso assoluto della CLI è registrato
nel catalogo come identità dell’adattatore.

```sh
sh scripts/test-docker-native.sh /percorso/docker.sock target/debug/nanofaas-control-plane /percorso/docker
```

La stessa prova funziona anche con Podman locale senza socket. È stata
eseguita con Podman Debian 4.3.1 e storage temporaneo. Il recupero richiede
che la CLI usi lo stesso stato Podman dopo il riavvio.

```sh
sh scripts/test-docker-native.sh - target/debug/nanofaas-control-plane /percorso/podman
```

Tutte e tre le varianti hanno risposto con HTTP 201, 200, 200 e 204.
Il test confronta l’ID della replica prima e dopo il riavvio del control
plane con catalogo persistente e verifica che la cancellazione la
rimuova. La prova copre una funzione ordinaria. [Issue Java #339](https://github.com/Nanofaas/nanofaas/issues/339)
· [Issue Java #340](https://github.com/Nanofaas/nanofaas/issues/340)


## One-shot con SDK Rust su Docker Engine reale

La prova locale usa il workload `one-shot-workload` e l’SDK Rust dal
commit Java `8a681ff4a83badd28f8350f68f227737e8cb5ce8`. Docker Engine
20.10.24 esegue il control plane e la funzione nella stessa rete nominata.
La prova registra la funzione, invoca due volte la stessa replica,
riavvia il control plane, verifica il riuso dell’ID e invoca di nuovo.
Controlla output, ricevute `RELEASED` del runtime originale, esattamente
tre handler con esito positivo e la rimozione della replica al DELETE.
Lo stesso test passa con Docker CLI 20.10.24 e Podman 4.3.1.
Per le CLI il control plane e il client di test raggiungono il runtime
alla porta pubblicata su loopback. La prova usa il binario debug.

```sh
set -eu
sources=$(mktemp -d)
trap 'rm -rf "$sources"' EXIT
git -C ../nanofaas archive 8a681ff4a83badd28f8350f68f227737e8cb5ce8 \
  functions/rust/one-shot-workload sdks/rust |
  tar -x -C "$sources"
cargo build --locked --offline --target-dir "$sources/target" \
  --manifest-path "$sources/functions/rust/one-shot-workload/Cargo.toml"
cargo build --locked --offline --no-default-features \
  --features container-deployment-provider -p nanofaas-control-plane
NANOFAAS_NATIVE_ONE_SHOT_BINARY="$sources/target/debug/one-shot-workload" \
  sh scripts/test-docker-native.sh /percorso/docker.sock target/debug/nanofaas-control-plane
```


Per le CLI usa lo stesso workload e il socket o l’adattatore della
prova ordinaria.

```sh
export NANOFAAS_NATIVE_ONE_SHOT_BINARY="$sources/target/debug/one-shot-workload"
sh scripts/test-docker-native.sh /percorso/docker.sock target/debug/nanofaas-control-plane /percorso/docker
sh scripts/test-docker-native.sh - target/debug/nanofaas-control-plane /percorso/podman
```

## Immagine locale dal comando deploy

`nanofaas deploy -f function.yaml --runtime docker --local-image`
usa lo store immagini condiviso con il provider `container-local`.
È disponibile anche `--runtime podman`. Il manifest deve indicare
`x-cli.build.push: false` e usare `DEPLOYMENT`, anche per default.
La CLI verifica l’ID completo dell’immagine appena costruita nello
store selezionato e applica quello stesso ID. Senza il flag si applicano
il tag e la politica di pubblicazione del manifest.

La prova nativa con entrambi i runtime ha eseguito il workload SDK
originale e rimosso la funzione. [Revisione e test](../reviews/2026-12-05-local-deploy-candidate.md)
