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
