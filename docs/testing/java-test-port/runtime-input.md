# Input della libreria execution-runtime

Questa scheda confronta i 10 metodi Java di
`platform/libs/execution-runtime/.../controlplane/input`. Rust ammette
input contenuti nel testo JSON della richiesta. L'estimatore Java
esercita anche valori JVM in-process che non arrivano a quel confine.

| Caso Java · `RawJsonInputTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `retainedBytesAreTheTextPlusAFixedOverhead` | La prenotazione conta i byte raw più 64 byte di overhead | Equivalente · `soak_metrics_track_live_owners_and_release_after_completion` osserva 65 byte per il singolo byte di input `1`. Il wire raw è esercitato da `invoke_preserves_the_wire_spelling_of_json_inputs` |
| `eachShapeLimitStillRejects` | Profondità, larghezza, nodi e byte rifiutano l'eccesso | Equivalente · `input_shape_limits_match_the_java_token_counts` verifica i limiti esatti di forma. `near_input_shape_limits_clean_up_resources` verifica i quattro rifiuti HTTP e l'assenza di dispatch |

| Caso Java · `RetainedInputEstimatorTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `scalarsArePricedByTheirJavaRepresentation` | La prenotazione usa il costo della rappresentazione effettiva | Specifico JVM per peso e overhead dei singoli tipi Java. Il caso Rust usa byte raw e overhead fisso |
| `anArrayIsNotARepresentationEither` | Un array JVM arbitrario non entra nel budget tramite una stima fittizia | Specifico della rappresentazione in-process. Un array JSON si ammette e si valuta come testo raw con limiti di forma |
| `largeSupportedValueCrossingTheByteBudgetIsRejectedWithoutArithmeticWraparound` | Un valore riconosciuto ma troppo grande deve essere rifiutato per byte | Equivalente · `near_input_shape_limits_clean_up_resources` verifica `byte_limit`, nessun dispatch e nessuna quota residua. Il calcolo Rust usa somma saturante |
| `sparseOverCapacityJdkListIsRejectedInsteadOfPricedByLogicalSize` | La sola dimensione logica di una lista Java non basta a prezzarne la memoria | Specifico del backing array JVM. Rust quota la rappresentazione raw |
| `sparseOverCapacityJdkMapIsRejectedInsteadOfPricingItsEmptyLogicalSize` | Una mappa JVM svuotata può avere allocazioni trattenute | Specifico della capacità interna della mappa Java. Rust quota il buffer JSON ricevuto |
| `opaqueLocalObjectIsRejectedRatherThanGivenASymbolicEstimate` | L'estimatore non assegna un peso fittizio a oggetti opachi | Specifico degli oggetti in-process Java. Le richieste Rust accettano solo input deserializzabile come JSON raw |
| `customCollectionIsRejectedWithoutInvokingPotentiallyUnboundedUserCode` | Rifiutare collezioni Java personalizzate senza eseguirne metodi utente | Specifico della collezione JVM. Il percorso Rust esamina token JSON e non richiama metodi dell'oggetto ricevuto |
| `repeatedOpaqueRejectionsDoNotAccumulateEstimatorState` | Rifiuti ripetuti non trattengono risorse né bloccano un input valido | Specifico Java per il tipo di rifiuto. `near_input_shape_limits_clean_up_resources` e `repeated_local_invocations_return_every_ownership_slot_to_zero` verificano il rilascio dopo validazione e invocazioni |

## Comando della baseline Java

```sh
./gradlew --offline -PjavaVersion=25 :execution-runtime:test \
  --tests 'it.unimib.datai.nanofaas.controlplane.input.*'
```
