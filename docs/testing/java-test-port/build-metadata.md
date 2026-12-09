# Build metadata, contratto HTTP e provenienza

Il provider risolve al primo accesso un valore immutabile. Cargo e xtask
forniscono l’identità incorporata. Il manifest separato descrive lo
stesso artefatto e ne conserva il digest. L’host fornisce architettura e
kernel. La risposta conserva le chiavi Java, anche quando il port
espone un valore nullo.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `BuildMetadataControllerTest.describeReturnsTheProvidersMetadata` | L’handler restituisce i metadati del provider | Equivalente al confine HTTP · `metadata_endpoint_has_the_java_field_shape_and_nullable_values` usa il router di produzione e controlla i valori effettivi. |
| `BuildMetadataControllerTest.httpResponseExposesExactFieldNamesAndNullableValues` | Le chiavi pubbliche mantengono grafia e null espliciti | Portato al confine HTTP per l’oggetto baseImages completo. La stessa prova verifica già le chiavi degli altri oggetti e `missing_values_are_serialized_as_null_not_omitted` verifica la matrice delle assenze. |
| `BuildMetadataControllerTest.httpResponseSerializesRealValues` | I dati reali di build e host sono esposti sul wire | Portato alla prova HTTP con versione Cargo, identità di compilazione esplicita e release Linux da /proc. Il confronto con il manifest è stato verificato anche su un artefatto xtask esistente. |
| `BuildMetadataProviderTest.normalizesAarch64ToArm64` | Alias aarch64 produce arm64 | Equivalente · `architecture_normalization_matches_the_java_rules`. |
| `BuildMetadataProviderTest.normalizesAmd64ToX86_64` | Alias amd64 produce x86_64 | Equivalente · la stessa prova verifica anche x64 e x86_64. |
| `BuildMetadataProviderTest.unknownArchitectureIsNull` | Architettura sconosciuta o assente produce null | Equivalente · la matrice include sparc e assenza. |
| `BuildMetadataProviderTest.missingEverythingProducesNullFields` | Valori assenti si serializzano come null | Equivalente per i campi condivisi · `empty_sources_produce_the_java_null_shape`. La build Rust conosce sempre il proprio tipo. |
| `BuildMetadataProviderTest.sortsModulesFromProperties` | La lista è ordinata, il valore assente è null | Equivalente · `modules_parsing_sorts_and_keeps_unknown_as_null` verifica entrambe le forme. L’input Rust viene incorporato a compilazione. |
| `BuildMetadataProviderTest.sortsGarbageCollectorNames` | I collector JVM vengono ordinati | Specifico Java · l’asserzione Rust è garbageCollectors presente e nullo. |
| `BuildMetadataProviderTest.kernelVersionComesFromOsVersion` | Il valore deriva dall’host | Portato al confine della sorgente Rust · la prova HTTP confronta il valore con il release kernel di /proc o null se non accessibile. |
| `BuildMetadataProviderTest.vmIsNullWhenJavaVmNameAbsentEvenUnderNativeImageMarker` | Il marcatore native-image non inventa il nome della JVM | Specifico Java · il server Rust espone vm come null. |
| `BuildMetadataProviderTest.vmComesFromJavaVmNameAlone` | Il valore JVM deriva esclusivamente dalla proprietà Java | Specifico Java · il server Rust espone vm come null. |
| `BuildMetadataProviderTest.buildTypeFallsBackToNativeImageMarkerWhenPropertyAbsent` | L’assenza del tipo esplicito abilita il fallback Graal native-image | Specifico Java · la build Rust dichiara il proprio tipo esplicito. |
| `BuildMetadataProviderTest.buildTypePropertyWinsOverNativeImageMarker` | L’identità nota dell’artefatto ha precedenza su una supposizione | Specifico Java per il confronto delle due fonti. `fixed_sources_serialize_exact_field_names_and_values` verifica il tipo Rust esplicito. |
| `BuildMetadataProviderTest.malformedDirtyPropertyIsNull` | Un flag dirty malformato non dichiara il sorgente pulito | Equivalente · `dirty_parsing_keeps_unknown_as_null` copre assenza, stringa vuota, valore errato e i due booleani. |
| `BuildMetadataProviderTest.baseImagesComeFromEnv` | Java legge la coppia di immagini di base dalle variabili di build | Scostamento documentato nel port · `metadata_endpoint_has_the_java_field_shape_and_nullable_values` verifica le due chiavi con valore null. |
| `BuildMetadataProviderTest.readsVersionRevisionDirtyTypeVariantOptimizationFromProperties` | L’identità di build viene restituita da campi espliciti | Portato al confine di compilazione Rust con variabili esplicite, package version di Cargo e verifica di tipo, profilo e ottimizzazione. |
| `BuildMetadataProviderTest.getReturnsSameImmutableInstanceEveryCall` | Chiamate ripetute riusano lo stesso valore immutabile | Equivalente · `metadata_is_resolved_once_and_reused` confronta l’indirizzo dell’istanza. |
| `BuildMetadataProviderTest.productionConstructorLoadsGeneratedBuildPropertiesResource` | La build include i metadati generati e il provider li legge davvero | Equivalente al meccanismo Rust · le esecuzioni HTTP con identità esplicita verificano l’inclusione. Verificato anche l’artefatto xtask accanto al proprio manifest. |
| `BuildMetadataProviderTest.productionConstructorToleratesMissingBuildPropertiesResource` | Senza identità generata la risposta rimane valida e usa null | Equivalente al meccanismo Rust · la prova HTTP in Cargo diretto verifica la risposta senza le tre variabili di identità. |
| `GeneratedBuildMetadataTest.generatedPropertiesSatisfyProvider` | Il metadato generato dalla build è coerente con quello pubblicato dal binario | Equivalente per l’artefatto del port · digest verificato e risposta HTTP confrontata con sourceCommit, effectiveModules e profile del manifest. `manifest_identity_environment_agrees_with_manifest_fields` verifica la generazione nell’xtask. |
